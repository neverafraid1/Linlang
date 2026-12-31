//! Canonical Emby-compatible library options defaults and normalization.
//!
//! Lives in `emby-core` so API routes, background scanners, and metadata
//! services all share the same defaults without cross-layer dependencies.

use serde_json::{Value, json};
use std::path::{Component, Path, PathBuf};

/// Decode every root before using any of them to authorize a catalog mutation.
pub fn physical_library_roots(paths: &Value) -> Result<Vec<PathBuf>, String> {
    let paths = paths.as_array().ok_or("Invalid library mount paths")?;
    let mut roots: Vec<PathBuf> = Vec::with_capacity(paths.len());
    for raw in paths {
        let raw = raw.as_str().ok_or("Invalid library mount path")?;
        let path = Path::new(raw);
        if raw.trim() != raw || !valid_library_path(path) {
            return Err(format!("Invalid library mount path {raw:?}"));
        }
        roots.push(path.to_owned());
    }
    // Root resolution walks this list in reverse to prefer nested mounts.
    roots.sort_by(|a, b| {
        a.components()
            .count()
            .cmp(&b.components().count())
            .then_with(|| a.cmp(b))
    });
    if let Some(pair) = roots.windows(2).find(|pair| pair[0] == pair[1]) {
        return Err(format!("Duplicate library mount path {:?}", pair[0]));
    }
    Ok(roots)
}

pub fn valid_library_path(path: &Path) -> bool {
    path.is_absolute()
        && path.to_str().is_some_and(|s| !s.contains('\0'))
        && !path.components().any(|c| c == Component::ParentDir)
}

pub fn canonicalize_collection_type(raw: &str) -> String {
    let normalized = raw.trim().to_ascii_lowercase();
    match normalized.as_str() {
        "tvshows" | "movies" | "music" | "musicvideos" | "homevideos" | "boxsets" | "mixed"
        | "playlists" | "books" | "photos" | "folders" => normalized,
        _ => raw.to_owned(),
    }
}

pub fn is_tv_collection_type(raw: &str) -> bool {
    raw.trim().eq_ignore_ascii_case("tvshows")
}

pub fn is_movie_collection_type(raw: &str) -> bool {
    raw.trim().eq_ignore_ascii_case("movies")
}

/// Check reserved names before API clear markers or defaults can discard evidence
/// of a second, misspelled policy. Other Emby extensions are opaque to us.
pub fn validate_library_option_keys(
    options: &serde_json::Map<String, Value>,
) -> Result<(), String> {
    for key in options.keys() {
        if matches!(
            key.as_str(),
            "LinlangAllowMassDelete"
                | "LinlangMountSentinelFile"
                | "LinlangDeepDelete"
                | "LinlangEmbyImport"
                | "LinlangSystemBoxsets"
                | "LinlangVirtualLibrary"
                | "LinlangExtractMediaInfoDuringLibraryScan"
                | "LinlangRefreshMetadataDuringLibraryScan"
                | "EnableMultiVersionByFiles"
                | "enableMultiVersionByFiles"
        ) {
            continue;
        }
        let normalized = key.trim().replace(['_', '-'], "").to_ascii_lowercase();
        if normalized.starts_with("linlang")
            || matches!(
                normalized.as_str(),
                "deepdelete"
                    | "mountsentinel"
                    | "mountsentinelfile"
                    | "allowmassdelete"
                    | "allowmassdeletion"
                    | "allowmassdeletiononscan"
                    | "allowmassdeleteonscan"
                    | "massdeletionminitems"
                    | "massdeletionthresholdpercent"
                    | "enablemultiversionbyfiles"
            )
        {
            return Err(format!(
                "Unknown or noncanonical LibraryOptions key {key:?}"
            ));
        }
    }
    if options
        .get("LinlangDeepDelete")
        .is_some_and(|v| !v.is_boolean())
    {
        return Err("LinlangDeepDelete must be a boolean".into());
    }
    if options.contains_key("EnableMultiVersionByFiles")
        && options.contains_key("enableMultiVersionByFiles")
    {
        return Err("Duplicate EnableMultiVersionByFiles options".into());
    }
    Ok(())
}

/// Persisted values must be booleans, including when the default is enabled.
pub fn enable_multi_version_by_files(options: &Value) -> Result<bool, String> {
    let opts = options
        .as_object()
        .ok_or("LibraryOptions must be an object")?;
    validate_library_option_keys(opts)?;
    match opts
        .get("EnableMultiVersionByFiles")
        .or_else(|| opts.get("enableMultiVersionByFiles"))
    {
        None => Ok(true),
        Some(Value::Bool(enabled)) => Ok(*enabled),
        Some(_) => Err("EnableMultiVersionByFiles must be a boolean".into()),
    }
}

/// Emby's baseline options supplied to a newly created video library.
///
/// Clients may omit `LibraryOptions` when creating a virtual folder, but the
/// server must still persist the same defaults returned by AvailableOptions.
pub fn default_library_options(content_type: &str) -> Value {
    let is_tv = is_tv_collection_type(content_type);
    let default_type_options = if is_tv {
        vec![
            default_type_option("Series", vec!["TheMovieDb"], vec!["TheMovieDb"]),
            default_type_option("Season", vec!["TheMovieDb"], vec!["TheMovieDb"]),
            default_type_option(
                "Episode",
                vec!["TheMovieDb"],
                vec!["TheMovieDb", "Image Capture"],
            ),
        ]
    } else {
        vec![default_type_option(
            "Movie",
            vec!["TheMovieDb"],
            vec!["TheMovieDb"],
        )]
    };

    json!({
        "EnableArchiveMediaFiles": false,
        "EnablePhotos": true,
        "EnableRealtimeMonitor": true,
        "EnableMarkerDetection": false,
        "EnableMarkerDetectionDuringLibraryScan": false,
        "IntroDetectionFingerprintLength": 10,
        "LinlangExtractMediaInfoDuringLibraryScan": false,
        "LinlangRefreshMetadataDuringLibraryScan": true,
        "EnableChapterImageExtraction": false,
        "ExtractChapterImagesDuringLibraryScan": false,
        "DownloadImagesInAdvance": false,
        "CacheImages": false,
        "ExcludeFromSearch": false,
        "EnablePlexIgnore": false,
        "PathInfos": [],
        "IgnoreHiddenFiles": false,
        "IgnoreFileExtensions": [],
        "SaveLocalMetadata": false,
        "SaveArtworkIntoMediaFolders": false,
        "SaveMetadataHidden": false,
        "SaveLocalThumbnailSets": false,
        "ImportPlaylists": true,
        "EnableAutomaticSeriesGrouping": true,
        "ShareEmbeddedMusicAlbumImages": true,
        "EnableEmbeddedTitles": false,
        "EnableAudioResume": false,
        "AutoGenerateChapters": true,
        "MergeTopLevelFolders": false,
        "AutoGenerateChapterIntervalMinutes": 5,
        "AutomaticRefreshIntervalDays": 0,
        "PlaceholderMetadataRefreshIntervalDays": 0,
        "PreferredMetadataLanguage": "zh-CN",
        "PreferredImageLanguage": "",
        "MetadataCountryCode": "",
        "ContentType": content_type,
        "MetadataSavers": [],
        "DisabledLocalMetadataReaders": [],
        "DisabledLyricsFetchers": [],
        "SaveLyricsWithMedia": true,
        "LyricsDownloadMaxAgeDays": 180,
        "LyricsFetcherOrder": [],
        "LyricsDownloadLanguages": [],
        "DisabledSubtitleFetchers": ["Open Subtitles"],
        "SubtitleFetcherOrder": [],
        "SkipSubtitlesIfEmbeddedSubtitlesPresent": false,
        "SkipSubtitlesIfAudioTrackMatches": false,
        "SubtitleDownloadLanguages": [],
        "SubtitleDownloadMaxAgeDays": 180,
        "RequirePerfectSubtitleMatch": true,
        "SaveSubtitlesWithMedia": true,
        "ForcedSubtitlesOnly": false,
        "HearingImpairedSubtitlesOnly": false,
        "TypeOptions": default_type_options,
        "CollapseSingleItemFolders": false,
        "ForceCollapseSingleItemFolders": false,
        "EnableAdultMetadata": false,
        "ImportCollections": false,
        "EnableMultiVersionByFiles": true,
        "EnableMultiVersionByMetadata": true,
        "EnableMultiPartItems": true,
        "MinCollectionItems": 2,
        "MinResumePct": 2,
        "MaxResumePct": 90,
        "MinResumeDurationSeconds": 120,
        "ThumbnailImagesIntervalSeconds": -1,
        "SampleIgnoreSize": 314572800
    })
}

/// Hydrate missing keys from `default_library_options` without replacing
/// explicitly saved options (except treating an empty `TypeOptions` list as unset).
pub fn effective_library_options(options: &Value, content_type: &str) -> Value {
    let mut effective = default_library_options(content_type);
    let Some(configured) = options.as_object() else {
        return effective;
    };
    let Some(target) = effective.as_object_mut() else {
        return effective;
    };
    // The HTTP layer passes through the original JSON keys. Do not introduce
    // a conflicting PascalCase default when the client used camelCase.
    if configured.contains_key("enableMultiVersionByFiles") {
        target.remove("EnableMultiVersionByFiles");
    }
    for (key, value) in configured {
        if key == "TypeOptions" && value.as_array().is_some_and(Vec::is_empty) {
            continue;
        }
        target.insert(key.clone(), value.clone());
    }
    effective
}

fn default_type_option(
    item_type: &str,
    metadata_fetchers: Vec<&str>,
    image_fetchers: Vec<&str>,
) -> Value {
    json!({
        "Type": item_type,
        "MetadataFetchers": metadata_fetchers,
        "MetadataFetcherOrder": [],
        "ImageFetchers": image_fetchers,
        "ImageFetcherOrder": [],
        "ImageOptions": [],
    })
}

pub fn library_option_bool(options: &serde_json::Value, key: &str, default: bool) -> bool {
    options
        .get(key)
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(default)
}

/// Shared filename policy for discovery and transactional moves. Keeping this
/// here lets both scanner and persistence use the same release boundaries.
pub mod file_grouping {
    use std::path::{Path, PathBuf};
    use std::sync::LazyLock;

    /// 从文件名解析媒体名称和年份
    /// "Big Buck Bunny (2008)" -> ("Big Buck Bunny", Some(2008))
    pub fn parse_media_name(stem: &str) -> (String, Option<i32>) {
        static PARENTHESIZED_YEAR: LazyLock<Option<regex::Regex>> = LazyLock::new(|| {
            regex::Regex::new(
                r"(?x)
            ^(?P<name>.*?)
            [\s._-]*[\(（](?P<year>(?:18|19|20)\d{2})[\)）]
            ",
            )
            .ok()
        });

        let cleaned = crate::media_name::strip_provider_id_tags(stem);
        let trimmed = cleaned.trim();
        if let Some(captures) = PARENTHESIZED_YEAR
            .as_ref()
            .and_then(|re| re.captures(trimmed))
            && let Some(name) = captures.name("name")
            && let Some(year) = captures
                .name("year")
                .and_then(|value| value.as_str().parse::<i32>().ok())
            && year > 1888
            && year < 2100
        {
            return (name.as_str().trim().to_string(), Some(year));
        }
        (
            crate::media_name::movie_title_without_empty_year(trimmed).to_owned(),
            None,
        )
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct MovieFolderContext {
        pub name: String,
        pub year: Option<i32>,
        pub source_group: String,
    }

    /// Loose files share a candidate only within one directory and one release.
    /// Keep year, provider tags and episode coordinates in the key. A directory
    /// prefix lets the existing directory-rename operation move these keys too.
    pub fn loose_release_group(path: &Path, stem: &str) -> Option<String> {
        use crate::media_name::{clean_release_title, is_movie_segment};
        if is_movie_segment(stem) {
            return None;
        }
        let title = clean_release_title(stem).to_ascii_lowercase();
        if title.is_empty() || title.contains(['/', '\\']) {
            return None;
        }
        Some(format!(
            "{}/file:{title}",
            path.parent()?.to_str()?.trim_end_matches('/')
        ))
    }

    /// A year-named or explicitly tagged movie directory is only a candidate package boundary. It
    /// groups files whose release title matches the directory, but never lets a
    /// misplaced second film inherit the directory movie's presentation.
    pub fn movie_folder_context(
        media_path: &Path,
        library_paths: &[PathBuf],
        file_stem: &str,
    ) -> Option<MovieFolderContext> {
        let direct_parent = media_path.parent()?;
        let bdmv_package = direct_parent
            .file_name()
            .is_some_and(|name| name.eq_ignore_ascii_case("stream"))
            && direct_parent
                .parent()
                .and_then(Path::file_name)
                .is_some_and(|name| name.eq_ignore_ascii_case("bdmv"));
        let folder = if bdmv_package {
            direct_parent.parent()?.parent()?
        } else {
            direct_parent
        };
        if library_paths
            .iter()
            .any(|library_path| library_path == folder)
        {
            return None;
        }
        let folder_name = folder.file_name()?.to_str()?;
        let (name, year) = parse_media_name(folder_name);
        use crate::media_name::{extract_provider_ids_from_text, matches_movie_folder};
        let folder_tags = extract_provider_ids_from_text(folder_name);
        if year.is_none() && folder_tags.is_empty() {
            return None;
        }
        if !bdmv_package && !matches_movie_folder(folder_name, file_stem) {
            return None;
        }
        // File-only identity tags cannot be discarded into a folder-wide group.
        if extract_provider_ids_from_text(file_stem)
            .iter()
            .any(|(key, value)| folder_tags.get(key) != Some(value))
        {
            return None;
        }
        (!name.trim().is_empty()).then(|| MovieFolderContext {
            name,
            year,
            source_group: folder.to_string_lossy().to_string(),
        })
    }

    pub fn automatic_source_group(
        enabled: bool,
        item_type: &str,
        path: &Path,
        stem: &str,
        folder: Option<MovieFolderContext>,
    ) -> Option<String> {
        if !enabled {
            return None;
        }
        match (folder, item_type) {
            (Some(folder), "Movie") => Some(folder.source_group),
            (None, "Movie" | "Episode") => loose_release_group(path, stem),
            _ => None,
        }
    }

    /// Decode display text only. Keep literal '+' and malformed percent escapes
    /// verbatim and reject invalid UTF-8 or embedded NUL.
    pub fn decode_percent_encoded_display_text(value: &str) -> Option<String> {
        if !value.contains('%') {
            return None;
        }
        let mut bytes = Vec::with_capacity(value.len());
        let mut remaining = value.as_bytes();
        while let [first, rest @ ..] = remaining {
            if *first == b'%'
                && let [hi, lo, tail @ ..] = rest
                && let (Some(h), Some(l)) =
                    (char::from(*hi).to_digit(16), char::from(*lo).to_digit(16))
            {
                bytes.push((h * 16 + l) as u8);
                remaining = tail;
            } else {
                bytes.push(*first);
                remaining = rest;
            }
        }
        let decoded = String::from_utf8(bytes).ok()?;
        (decoded != value && !decoded.contains('\0')).then_some(decoded)
    }

    pub fn strm_display_file_stem(raw_stem: &str, is_strm: bool) -> String {
        if is_strm && let Some(decoded) = decode_percent_encoded_display_text(raw_stem) {
            return decoded;
        }
        raw_stem.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn physical_roots_keep_nested_mounts_and_reject_lossy_input() {
        assert_eq!(physical_library_roots(&json!([])), Ok(Vec::new()));
        assert_eq!(
            physical_library_roots(&json!(["/media/tv", "/media"])),
            Ok(vec![PathBuf::from("/media"), PathBuf::from("/media/tv")])
        );
        for paths in [
            json!(null),
            json!(["/media", null]),
            json!(["/media", ""]),
            json!(["/media", "relative"]),
            json!(["/media", "/media/../other"]),
            json!(["/media", "/media/"]),
            json!(["/media", "/media "]),
        ] {
            assert!(physical_library_roots(&paths).is_err(), "{paths}");
        }
    }

    #[test]
    fn filename_grouping_defaults_only_when_absent() {
        assert_eq!(enable_multi_version_by_files(&json!({})), Ok(true));
        for enabled in [true, false] {
            assert_eq!(
                enable_multi_version_by_files(&json!({"EnableMultiVersionByFiles": enabled})),
                Ok(enabled)
            );
        }
        for bad in [json!(null), json!(1), json!("false"), json!([])] {
            assert!(
                enable_multi_version_by_files(&json!({"EnableMultiVersionByFiles": bad})).is_err()
            );
        }
    }

    #[test]
    fn collection_types_preserve_unknown_extensions() {
        assert_eq!(canonicalize_collection_type(" TVShows "), "tvshows");
        assert!(is_tv_collection_type(" TvShows "));
        assert!(is_movie_collection_type(" Movies "));
        assert_eq!(canonicalize_collection_type("PluginType"), "PluginType");
    }
}
