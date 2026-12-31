//! Validate the scraping subset before hydrating the shared library document.
//! Other subsystems own the remaining top-level options.
use crate::execution::ScrapeError;
use serde_json::Value;
use std::collections::HashSet;

fn invalid(field: &str) -> ScrapeError {
    ScrapeError::ValidationError(format!("Invalid stored library scraping option {field}"))
}

fn array<'a>(object: &'a Value, key: &str) -> Result<&'a [Value], ScrapeError> {
    match object.get(key) {
        None => Ok(&[]),
        Some(Value::Array(values)) => Ok(values),
        Some(_) => Err(invalid(key)),
    }
}

fn check_names(object: &Value, key: &str, providers: bool) -> Result<(), ScrapeError> {
    let mut seen = HashSet::new();
    for entry in array(object, key)? {
        let name = entry
            .as_str()
            .filter(|v| !v.is_empty() && *v == v.trim())
            .ok_or_else(|| invalid(key))?;
        let canonical = if providers {
            super::FETCHERS
                .iter()
                .map(|(name, _, _)| *name)
                .chain([
                    "Image Capture",
                    "The Open Movie Database",
                    "Unified IntroDb",
                ])
                .find(|provider| super::fetcher_matches(name, provider))
                .ok_or_else(|| invalid(key))?
        } else {
            name
        };
        if !seen.insert(canonical.to_ascii_lowercase()) {
            return Err(invalid(key));
        }
    }
    Ok(())
}

fn check_number(
    object: &Value,
    key: &str,
    range: std::ops::RangeInclusive<u64>,
) -> Result<(), ScrapeError> {
    if let Some(value) = object.get(key)
        && !value.as_u64().is_some_and(|n| range.contains(&n))
    {
        return Err(invalid(key));
    }
    Ok(())
}

fn check_type(
    entry: &Value,
    allowed: &[&str],
    seen: &mut HashSet<String>,
    image: bool,
) -> Result<(), ScrapeError> {
    let field = if image { "ImageOptions" } else { "TypeOptions" };
    let object = entry.as_object().ok_or_else(|| invalid(field))?;
    let kind = object
        .get("Type")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid(field))?;
    if !allowed.iter().any(|value| value.eq_ignore_ascii_case(kind))
        || !seen.insert(kind.to_ascii_lowercase())
    {
        return Err(invalid(field));
    }
    let keys: &[&str] = if image {
        &["Type", "Limit", "MinWidth"]
    } else {
        &[
            "Type",
            "MetadataFetchers",
            "MetadataFetcherOrder",
            "ImageFetchers",
            "ImageFetcherOrder",
            "ImageOptions",
        ]
    };
    if object.keys().any(|key| !keys.contains(&key.as_str())) {
        return Err(invalid(field));
    }
    Ok(())
}

pub(crate) fn validate_options(raw: &Value) -> Result<(), ScrapeError> {
    if !raw.is_object() {
        return Err(invalid("LibraryOptions"));
    }
    // These keys only apply inside a type entry. Accepting them here
    // would silently re-enable the default fetchers or image limits.
    for key in [
        "MetadataFetchers",
        "ImageFetchers",
        "ImageOptions",
        "MetadataFetcherOrder",
        "ImageFetcherOrder",
    ] {
        if raw.get(key).is_some() {
            return Err(invalid(key));
        }
    }
    for key in [
        "SaveLocalMetadata",
        "SaveArtworkIntoMediaFolders",
        "EnableAdultMetadata",
        "ImportCollections",
        "LinlangRefreshMetadataDuringLibraryScan",
    ] {
        if raw.get(key).is_some_and(|v| !v.is_boolean()) {
            return Err(invalid(key));
        }
    }
    for key in [
        "PreferredImageLanguage",
        "PreferredMetadataLanguage",
        "MetadataCountryCode",
    ] {
        if raw.get(key).is_some_and(|v| !v.is_string()) {
            return Err(invalid(key));
        }
    }
    check_number(raw, "MinCollectionItems", 1..=50)?;
    for key in [
        "DisabledLocalMetadataReaders",
        "LocalMetadataReaderOrder",
        "MetadataSavers",
    ] {
        check_names(raw, key, false)?;
    }
    let mut types = HashSet::new();
    for entry in array(raw, "TypeOptions")? {
        check_type(
            entry,
            &[
                "Movie",
                "Series",
                "Season",
                "Episode",
                "Person",
                "BoxSet",
                "MusicVideo",
            ],
            &mut types,
            false,
        )?;
        for key in [
            "MetadataFetchers",
            "MetadataFetcherOrder",
            "ImageFetchers",
            "ImageFetcherOrder",
        ] {
            check_names(entry, key, true)?;
        }
        let mut images = HashSet::new();
        for image in array(entry, "ImageOptions")? {
            check_type(
                image,
                &[
                    "Primary", "Backdrop", "Logo", "Banner", "Thumb", "Art", "Disc",
                ],
                &mut images,
                true,
            )?;
            check_number(image, "Limit", 0..=10)?;
            check_number(image, "MinWidth", 0..=u64::from(u32::MAX))?;
        }
    }
    Ok(())
}

pub(crate) fn persisted_options(raw: &Value, kind: &str) -> Result<Value, ScrapeError> {
    validate_options(raw)?;
    Ok(emby_core::library_options::effective_library_options(
        raw, kind,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn bad_options_never_reach_default_hydration() {
        for raw in [
            json!(null),
            json!(false),
            json!([]),
            json!({"DisabledLocalMetadataReaders":"Nfo"}),
            json!({"LocalMetadataReaderOrder":[true]}),
            json!({"LinlangRefreshMetadataDuringLibraryScan":"false"}),
            json!({"TypeOptions":{}}),
            json!({"MetadataFetchers":false}),
            json!({"ImageOptions":[{"Type":"Primary","Limit":"0"}]}),
            json!({"TypeOptions":[{"Type":"Movie","ImageOptions":null}]}),
            json!({"TypeOptions":[{"Type":"Movie","MetadataFetchers":["Unknown"]}]}),
            json!({"TypeOptions":[{"Type":"Movie","ImageFetchers":["FanArt","fanart.tv"]}]}),
            json!({"TypeOptions":[null]}),
            json!({"SaveLocalMetadata":null}),
            json!({"MetadataSavers":[null]}),
            json!({"TypeOptions":[{"Type":"Movie","ImageOptions":[{"Type":"Primary","MinWidth":-1}]}]}),
            json!({"TypeOptions":[{"Type":"Movie","MetadataFetchers":"TheMovieDb"}]}),
            json!({"TypeOptions":[{"Type":"Movie","ImageFetchers":[false]}]}),
            json!({"TypeOptions":[{"Type":"Movie","MetadataFetcherOrder":[""]}]}),
            json!({"TypeOptions":[{"Type":"Movie","ImageOptions":[{"Type":"Primary","Lmit":1}]}]}),
        ] {
            assert!(
                matches!(
                    persisted_options(&raw, "movies"),
                    Err(ScrapeError::ValidationError(_))
                ),
                "{raw}"
            );
        }
        for limit in [json!("0"), json!(-1), json!(11), json!(null), json!(0.5)] {
            let raw = json!({"TypeOptions":[{"Type":"Movie","ImageOptions":[{"Type":"Primary","Limit":limit}]}]});
            assert!(persisted_options(&raw, "movies").is_err());
        }
    }

    #[test]
    fn missing_fields_default_but_explicit_disable_survives() -> Result<(), ScrapeError> {
        let opts = persisted_options(&json!({}), "tvshows")?;
        validate_options(&opts)?;
        assert_eq!(opts["LinlangRefreshMetadataDuringLibraryScan"], true);
        let opts = persisted_options(
            &json!({"DisabledLocalMetadataReaders":["Nfo"],"TypeOptions":[{"Type":"Movie","MetadataFetchers":[],"ImageOptions":[{"Type":"Primary","Limit":0}]}]}),
            "movies",
        )?;
        let parsed = super::super::ScrapeOptions::from_library_options(&opts, "Movie");
        assert!(!parsed.read_local_metadata);
        assert!(parsed.metadata_fetchers_configured && parsed.metadata_fetcher_order.is_empty());
        assert_eq!(parsed.image_limit("Primary"), 0);
        Ok(())
    }
}
