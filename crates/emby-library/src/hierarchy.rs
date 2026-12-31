//! TV series and season hierarchy resolution.

use std::path::Path;

use crate::mount::{ScanReadError, probe_path_exists};
use emby_db::repo::items::MediaItemInsert;

#[derive(Debug, Clone)]
pub struct HierarchyItem {
    pub id: i64,
    pub version_path: Option<String>,
    pub catalog_changed: bool,
    pub needs_scrape: bool,
    pub force_title_search: bool,
    pub display_name: Option<String>,
    pub image_tags: serde_json::Value,
    pub backdrop_image_tags: serde_json::Value,
    pub has_provider_ids: bool,
}

pub fn season_display_name(season_number: Option<i32>) -> String {
    season_number
        .map(|n| format!("Season {n}"))
        .unwrap_or_else(|| "Season Unknown".into())
}

pub fn tv_display_names(series_name: &str, season_name: &str) -> serde_json::Value {
    serde_json::json!({
        "SeriesName": series_name,
        "SeasonName": season_name,
    })
}

async fn local_series_provider_ids(
    folder_path: Option<&Path>,
    series_nfo_path: Option<&Path>,
    read_local_metadata: bool,
) -> Result<Vec<(String, String)>, ScanReadError> {
    let mut raw = std::collections::HashMap::new();
    if read_local_metadata && let Some(path) = series_nfo_path {
        match emby_scanner::nfo::parse_file(path).await {
            Ok(nfo) => {
                for (provider, value) in nfo.provider_ids {
                    let trimmed = value.trim();
                    if !trimmed.is_empty() {
                        raw.insert(provider, trimmed.to_string());
                    }
                }
            }
            Err(emby_scanner::ScannerError::IoError(error))
                if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(emby_scanner::ScannerError::IoError(error)) => {
                return Err(ScanReadError::new(path, error));
            }
            Err(error) => {
                tracing::warn!(path = %path.display(), %error, "Failed to parse series NFO");
            }
        }
    }
    let nfo_has_trusted_id = ["Tmdb", "Tvdb", "Imdb", "Bangumi"].iter().any(|provider| {
        raw.iter()
            .any(|(k, v)| k.eq_ignore_ascii_case(provider) && !v.trim().is_empty())
    });
    if !nfo_has_trusted_id && let Some(dir) = folder_path {
        for (provider, value) in
            emby_scanner::provider_ids::extract_provider_ids_from_path(dir, "Series")
        {
            raw.entry(provider).or_insert(value);
        }
    }
    let mut ordered = Vec::new();
    for (key, norm) in [
        ("Tmdb", "tmdb"),
        ("Tvdb", "tvdb"),
        ("Imdb", "imdb"),
        ("Bangumi", "bangumi"),
    ] {
        if let Some(val) = raw
            .iter()
            .find_map(|(k, v)| k.eq_ignore_ascii_case(key).then_some(v))
        {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                ordered.push((norm.to_string(), trimmed.to_ascii_lowercase()));
            }
        }
    }
    Ok(ordered)
}

fn path_provider_ids_conflict(
    existing_path: Option<&str>,
    incoming_local_ids: &[(String, String)],
) -> bool {
    let Some(path_str) = existing_path.map(str::trim).filter(|p| !p.is_empty()) else {
        return false;
    };
    if incoming_local_ids.is_empty() {
        return false;
    }
    let existing_ids =
        emby_scanner::provider_ids::extract_provider_ids_from_path(Path::new(path_str), "Series");
    for (provider, incoming_val) in incoming_local_ids {
        if let Some(existing_val) = existing_ids
            .iter()
            .find_map(|(k, v)| k.eq_ignore_ascii_case(provider).then_some(v.trim()))
            && !existing_val.is_empty()
            && !existing_val.eq_ignore_ascii_case(incoming_val)
        {
            return true;
        }
    }
    false
}

/// Only an explicit negative existence check confirms a vanished path.
async fn path_confirmed_missing(path: &str) -> Result<bool, ScanReadError> {
    let path = Path::new(path);
    probe_path_exists(path)
        .await
        .map(|exists| !exists)
        .map_err(|error| ScanReadError::new(path, error))
}

/// Only update a synthetic container's stored folder path when its previous
/// path was unset or explicitly confirmed gone on disk (online/offline rename).
/// When two folders for the same show coexist simultaneously (or mount IO is
/// transiently unavailable), keep the established primary path stable.
async fn should_update_hierarchy_path(
    existing_path: Option<&str>,
    new_path: &str,
) -> Result<bool, ScanReadError> {
    let Some(old_path) = existing_path.map(str::trim).filter(|p| !p.is_empty()) else {
        return Ok(true);
    };
    if old_path == new_path {
        return Ok(false);
    }
    path_confirmed_missing(old_path).await
}

/// Return the primary path as stored after this scan's own folder update.
async fn resolve_hierarchy_version_path(
    pool: &emby_db::PgPool,
    id: i64,
    stored: Option<String>,
    discovered: Option<String>,
) -> anyhow::Result<(Option<String>, bool)> {
    if let Some(path) = discovered.as_deref()
        && should_update_hierarchy_path(stored.as_deref(), path).await?
    {
        return Ok(MediaItemInsert::update_synthetic_version_path(pool, id, path).await?);
    }
    Ok((stored, false))
}

// Pass only scan-owned fields to the locked merge. Replaying an earlier
// extra_data snapshot can overwrite unrelated edits made during discovery.
async fn update_search_labels(
    pool: &emby_db::PgPool,
    id: i64,
    patch: serde_json::Value,
) -> anyhow::Result<bool> {
    let update = emby_db::repo::items::MediaItemUpdate {
        extra_data: Some(patch),
        ..Default::default()
    };
    Ok(!update
        .apply_unlocked(pool, id)
        .await?
        .preserved_locked_target)
}

#[allow(clippy::too_many_arguments)]
pub async fn ensure_series_item(
    pool: &emby_db::PgPool,
    library_id: i64,
    name: &str,
    search_name: &str,
    year: Option<i32>,
    folder_path: Option<&Path>,
    series_nfo_path: Option<&Path>,
    read_local_metadata: bool,
) -> anyhow::Result<HierarchyItem> {
    let folder_path_str = folder_path.map(|path| path.to_string_lossy().into_owned());
    // Resolution priority:
    // 1. Exact folder path match (preserves identity after online directory renames)
    // 2. Local provider ID match from `tvshow.nfo` (when enabled) or folder `[tmdbid-...]`
    // 3. Name / OriginalTitle / ParsedName + compatible year match (excluding conflicting IDs)
    let mut existing = if let Some(path_str) = folder_path_str.as_deref() {
        emby_db::repo::items::find_synthetic_series_by_path(pool, library_id, path_str).await?
    } else {
        None
    };
    let local_ids = if existing.is_none() {
        local_series_provider_ids(folder_path, series_nfo_path, read_local_metadata).await?
    } else {
        Vec::new()
    };
    if existing.is_none() && !local_ids.is_empty() {
        existing = emby_db::repo::items::find_synthetic_series_by_provider_ids(
            pool, library_id, &local_ids,
        )
        .await?;
    }
    if existing.is_none() {
        let candidate = emby_db::repo::items::find_synthetic_series_by_name_and_year(
            pool, library_id, name, year, &local_ids,
        )
        .await?;
        if let Some(row) = candidate {
            let folder_tag_conflict = path_provider_ids_conflict(row.path.as_deref(), &local_ids);
            // Do not collapse a newly discovered explicitly ID-tagged folder onto
            // a DIFFERENT still-existing (or IO-uncertain) unscraped folder of the same name.
            let distinct_coexisting_unscraped = !local_ids.is_empty()
                && row.provider_ids == serde_json::json!({})
                && match (row.path.as_deref(), folder_path_str.as_deref()) {
                    (Some(old_path), Some(new_path)) if old_path != new_path => {
                        !path_confirmed_missing(old_path).await?
                    }
                    _ => false,
                };
            if !folder_tag_conflict && !distinct_coexisting_unscraped {
                existing = Some(row);
            }
        }
    }

    let parsed_identity = || {
        let mut fields = serde_json::json!({
            "ParsedName": name,
            "ParsedSearchName": search_name,
        });
        if let Some(year) = year {
            fields["ParsedYear"] = serde_json::json!(year);
        }
        fields
    };
    if let Some(row) = existing {
        let (version_path, path_changed) =
            resolve_hierarchy_version_path(pool, row.id, row.path, folder_path_str).await?;
        let has_provider_ids = row.provider_ids != serde_json::json!({});
        if has_provider_ids {
            return Ok(HierarchyItem {
                id: row.id,
                version_path,
                catalog_changed: path_changed,
                needs_scrape: false,
                force_title_search: false,
                display_name: Some(row.name),
                image_tags: row.image_tags,
                backdrop_image_tags: row.backdrop_image_tags,
                has_provider_ids: true,
            });
        }
        let search_name_changed = row
            .extra_data
            .get("ParsedSearchName")
            .and_then(serde_json::Value::as_str)
            .is_none_or(|previous| !previous.eq_ignore_ascii_case(search_name));
        let parsed_year_changed = year.is_some()
            && row
                .extra_data
                .get("ParsedYear")
                .and_then(serde_json::Value::as_i64)
                != year.map(i64::from);
        let search_changed = search_name_changed || parsed_year_changed;
        let patch = parsed_identity();
        let parsed_changed = patch.as_object().is_some_and(|fields| {
            fields
                .iter()
                .any(|(key, value)| row.extra_data.get(key) != Some(value))
        });
        let parsed_updated = parsed_changed && update_search_labels(pool, row.id, patch).await?;
        return Ok(HierarchyItem {
            id: row.id,
            version_path,
            catalog_changed: path_changed || parsed_updated,
            needs_scrape: true,
            force_title_search: search_changed,
            display_name: Some(row.name),
            image_tags: row.image_tags,
            backdrop_image_tags: row.backdrop_image_tags,
            has_provider_ids: false,
        });
    }

    let row = MediaItemInsert {
        name: name.to_string(),
        sort_name: Some(name.to_lowercase()),
        item_type: "Series".into(),
        library_id,
        path: folder_path_str,
        production_year: year,
        date_created: chrono::Utc::now(),
        is_folder: true,
        is_synthetic: true,
        extra_data: parsed_identity(),
        ..MediaItemInsert::default()
    };
    let (id, version_path) = row.insert_synthetic_container(pool).await?;
    Ok(HierarchyItem {
        id,
        version_path,
        catalog_changed: true,
        needs_scrape: true,
        force_title_search: false,
        display_name: Some(name.to_string()),
        image_tags: serde_json::json!({}),
        backdrop_image_tags: serde_json::json!([]),
        has_provider_ids: false,
    })
}

pub async fn ensure_season_item(
    pool: &emby_db::PgPool,
    library_id: i64,
    series_id: i64,
    series_name: &str,
    season_number: Option<i32>,
    folder_path: Option<&Path>,
) -> anyhow::Result<HierarchyItem> {
    let folder_path_str = folder_path.map(|path| path.to_string_lossy().into_owned());
    let name = season_display_name(season_number);

    if let Some(row) = emby_db::repo::items::find_synthetic_season_by_number(
        pool,
        library_id,
        series_id,
        season_number,
    )
    .await?
    {
        let (version_path, path_changed) =
            resolve_hierarchy_version_path(pool, row.id, row.path, folder_path_str).await?;
        let has_provider_ids = row.provider_ids != serde_json::json!({});
        let display_name = if has_provider_ids { row.name } else { name };
        // Only supply a missing search label. Display names come from the
        // catalog, so a renamed parent needs no write to an existing season.
        let missing_label = row
            .extra_data
            .get("SeriesName")
            .and_then(serde_json::Value::as_str)
            .is_none_or(str::is_empty)
            && !series_name.is_empty();
        let label_updated = missing_label
            && update_search_labels(pool, row.id, serde_json::json!({"SeriesName":series_name}))
                .await?;
        return Ok(HierarchyItem {
            id: row.id,
            version_path,
            catalog_changed: path_changed || label_updated,
            needs_scrape: !has_provider_ids,
            force_title_search: false,
            display_name: Some(display_name),
            image_tags: row.image_tags,
            backdrop_image_tags: row.backdrop_image_tags,
            has_provider_ids,
        });
    }

    let row = MediaItemInsert {
        name: name.clone(),
        sort_name: Some(format!(
            "{:04}-{}",
            season_number.unwrap_or(-1),
            name.to_lowercase()
        )),
        item_type: "Season".into(),
        library_id,
        parent_id: Some(series_id),
        series_id: Some(series_id),
        index_number: season_number,
        path: folder_path_str,
        date_created: chrono::Utc::now(),
        is_folder: true,
        is_synthetic: true,
        extra_data: tv_display_names(series_name, &name),
        ..MediaItemInsert::default()
    };
    let (id, version_path) = row.insert_synthetic_container(pool).await?;
    Ok(HierarchyItem {
        id,
        version_path,
        catalog_changed: true,
        needs_scrape: true,
        force_title_search: false,
        display_name: Some(name),
        image_tags: serde_json::json!({}),
        backdrop_image_tags: serde_json::json!([]),
        has_provider_ids: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn local_series_provider_ids_extracts_bangumi_from_nfo_and_folder() -> anyhow::Result<()>
    {
        let dir = tempfile::tempdir()?;
        let tagged_folder = dir.path().join("Frieren (2023) [bangumiid=400602]");
        tokio::fs::create_dir_all(&tagged_folder).await?;

        let from_folder = local_series_provider_ids(Some(&tagged_folder), None, true).await?;
        assert_eq!(from_folder, vec![("bangumi".into(), "400602".into())]);

        let nfo_path = tagged_folder.join("tvshow.nfo");
        tokio::fs::write(
            &nfo_path,
            "<tvshow><tmdbid>209867</tmdbid><bangumiid>400602</bangumiid></tvshow>",
        )
        .await?;
        let from_nfo =
            local_series_provider_ids(Some(&tagged_folder), Some(&nfo_path), true).await?;
        assert_eq!(
            from_nfo,
            vec![
                ("tmdb".into(), "209867".into()),
                ("bangumi".into(), "400602".into()),
            ]
        );

        let bangumi_only_nfo = dir.path().join("bangumi_only.nfo");
        tokio::fs::write(
            &bangumi_only_nfo,
            "<tvshow><bangumiid>400602</bangumiid></tvshow>",
        )
        .await?;
        let other_folder = dir.path().join("Frieren [tmdbid=999999]");
        tokio::fs::create_dir_all(&other_folder).await?;
        let nfo_anchors_identity =
            local_series_provider_ids(Some(&other_folder), Some(&bangumi_only_nfo), true).await?;
        assert_eq!(
            nfo_anchors_identity,
            vec![("bangumi".into(), "400602".into())]
        );

        // A missing NFO falls back cleanly to folder-name provider IDs without a prior stat.
        let missing_nfo = other_folder.join("missing.nfo");
        let fallback =
            local_series_provider_ids(Some(&other_folder), Some(&missing_nfo), true).await?;
        assert_eq!(fallback, vec![("tmdb".into(), "999999".into())]);
        Ok(())
    }
}
