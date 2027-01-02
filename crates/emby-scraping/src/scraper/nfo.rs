use super::*;

#[derive(Default)]
pub(super) struct LocalNfo {
    pub(super) metadata: Option<MetadataResult>,
    pub(super) write_path: Option<PathBuf>,
}

impl LocalNfo {
    async fn read_checked(path: &Path) -> emby_scanner::ScannerResult<Self> {
        use emby_scanner::ScannerError::IoError;
        let metadata = match parse_file(path).await {
            Ok(metadata) => Some(nfo_to_metadata_result(metadata)),
            Err(IoError(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                // A dangling symlink must never be replaced by a generated NFO.
                match tokio::fs::symlink_metadata(path).await {
                    Ok(_) => return Ok(Self::default()),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                    Err(error) => return Err(IoError(error)),
                }
            }
            Err(error @ IoError(_)) => return Err(error),
            Err(error) => {
                warn!(path = %path.display(), %error, "Preserving invalid local NFO");
                return Ok(Self::default());
            }
        };
        Ok(Self {
            metadata,
            write_path: Some(path.to_owned()),
        })
    }

    pub(super) async fn prepare(
        media_path: Option<&Path>,
        nfo_path: Option<&Path>,
        item_type: &str,
        options: &ScrapeOptions,
    ) -> emby_scanner::ScannerResult<Self> {
        let save = options.save_local_metadata && !options.fill_missing_only;
        let canonical = media_path.map(|path| nfo_path_for_media_item(path, item_type));
        let mut local = Self::default();
        if options.read_local_metadata
            && let Some(source) = nfo_path.or(canonical.as_deref())
        {
            local = Self::read_checked(source).await?;
            if local.write_path.is_none() {
                return Ok(local);
            }
        }
        // A separate scan source never authorizes replacing an unchecked target.
        if !save || canonical.is_none() {
            local.write_path = None;
        } else if let Some(path) = canonical.as_deref()
            && local.write_path.as_deref() != Some(path)
        {
            local.write_path = Self::read_checked(path).await?.write_path;
        }
        Ok(local)
    }
}

#[cfg(test)]
pub(super) async fn save_local_nfo(
    path: Option<&Path>,
    merged: &MetadataResult,
    item_type: &str,
) -> anyhow::Result<()> {
    save_local_nfo_data(path, &build_nfo_data(merged, item_type)).await
}

#[cfg(test)]
pub(super) async fn save_local_nfo_data(
    path: Option<&Path>,
    data: &NfoWriteData,
) -> anyhow::Result<()> {
    if let Some(path) = path {
        emby_scanner::nfo_writer::write_nfo(path, data).await?;
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum VerifiedNfoExportOutcome {
    Written,
    SkippedStaleSnapshot,
}

/// Acquire the canonical sidecar path lock for `path`, re-verify the caller's
/// authoritative entity/version snapshot while holding that lock, and either
/// skip writing on concurrent drift or publish the NFO under the same held lock.
pub(super) async fn export_local_nfo_with_verifier<B, V, VFut>(
    path: &Path,
    build_data: B,
    verify_snapshot: V,
) -> anyhow::Result<Result<VerifiedNfoExportOutcome, emby_scanner::ScannerError>>
where
    B: FnOnce() -> NfoWriteData,
    V: FnOnce() -> VFut,
    VFut: std::future::Future<Output = anyhow::Result<bool>>,
{
    let lock = match emby_scanner::sidecar::lock_sidecar_path(path).await {
        Ok(lock) => lock,
        Err(error) => return Ok(Err(emby_scanner::ScannerError::IoError(error))),
    };
    if !verify_snapshot().await? {
        return Ok(Ok(VerifiedNfoExportOutcome::SkippedStaleSnapshot));
    }
    let data = build_data();
    match write_nfo_with_held_lock(lock, path, &data).await {
        Ok(()) => Ok(Ok(VerifiedNfoExportOutcome::Written)),
        Err(error) => Ok(Err(error)),
    }
}

/// 把 NfoMetadata 转换为 MetadataResult
pub(super) fn nfo_to_metadata_result(nfo: NfoMetadata) -> MetadataResult {
    let actors: Vec<PersonInfo> = nfo
        .actors
        .into_iter()
        .map(|a| PersonInfo {
            name: a.name,
            role: a.role,
            order: a.order,
            image_url: a.thumb,
            provider_ids: a.provider_ids,
        })
        .collect();

    let directors: Vec<PersonInfo> = nfo
        .directors
        .into_iter()
        .map(|d| PersonInfo {
            name: d,
            role: Some("Director".into()),
            ..Default::default()
        })
        .collect();

    let writers: Vec<PersonInfo> = nfo
        .writers
        .into_iter()
        .map(|w| PersonInfo {
            name: w,
            role: Some("Writer".into()),
            ..Default::default()
        })
        .collect();

    MetadataResult {
        lock_data: nfo.lock_data,
        locked_fields: nfo.locked_fields,
        collection_id: nfo.collection_tmdb_id,
        collection_name: nfo.collection_name,
        production_locations: nfo.countries,
        title: nfo.title.or(nfo.episode_title),
        original_title: nfo.original_title,
        sort_title: nfo.sort_title,
        overview: nfo.plot,
        tagline: nfo.tagline,
        year: nfo.year,
        premiere_date: nfo.premiered.or(nfo.aired),
        status: nfo.status,
        runtime_minutes: nfo.runtime,
        community_rating: nfo.rating,
        official_rating: nfo.mpaa,
        genres: nfo.genres,
        tags: nfo.tags,
        studios: nfo.studios,
        directors,
        writers,
        actors,
        provider_ids: nfo.provider_ids,
        season_number: nfo.season,
        episode_number: nfo.episode,
        ..Default::default()
    }
}

fn nfo_root_type(item_type: &str) -> String {
    match item_type {
        "Series" => "tvshow".into(),
        "Season" => "season".into(),
        "Episode" => "episodedetails".into(),
        _ => "movie".into(),
    }
}

fn nfo_people_from_meta(meta: &MetadataResult) -> (Vec<String>, Vec<String>, Vec<NfoWriteActor>) {
    let directors = meta.directors.iter().map(|d| d.name.clone()).collect();
    let writers = meta.writers.iter().map(|w| w.name.clone()).collect();
    let actors = meta
        .actors
        .iter()
        .map(|a| NfoWriteActor {
            name: a.name.clone(),
            role: a.role.clone(),
            order: a.order,
            thumb: a.image_url.clone(),
            provider_ids: a.provider_ids.clone(),
        })
        .collect();
    (directors, writers, actors)
}

fn nfo_people_from_row(
    people: &serde_json::Value,
) -> (Vec<String>, Vec<String>, Vec<NfoWriteActor>) {
    let mut directors = Vec::new();
    let mut writers = Vec::new();
    let mut actors = Vec::new();
    let Some(entries) = people.as_array() else {
        return (directors, writers, actors);
    };
    for entry in entries {
        let Some(name) = entry
            .get("Name")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|name| !name.is_empty())
        else {
            continue;
        };
        match entry
            .get("Type")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("Actor")
        {
            "Director" => directors.push(name.to_owned()),
            "Writer" => writers.push(name.to_owned()),
            _ => {
                let role = entry
                    .get("Role")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|role| !role.is_empty())
                    .map(str::to_owned);
                let order = entry
                    .get("SortOrder")
                    .and_then(serde_json::Value::as_i64)
                    .and_then(|v| i32::try_from(v).ok());
                let thumb = entry
                    .get("ImageUrl")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|url| !url.is_empty())
                    .map(str::to_owned);
                let provider_ids = entry
                    .get("ProviderIds")
                    .map(provider_ids_json_to_map)
                    .unwrap_or_default();
                actors.push(NfoWriteActor {
                    name: name.to_owned(),
                    role,
                    order,
                    thumb,
                    provider_ids,
                });
            }
        }
    }
    (directors, writers, actors)
}

fn json_string_vec(value: &serde_json::Value) -> Vec<String> {
    value
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .collect()
}

fn non_empty_string(value: &str) -> Option<String> {
    let trimmed = value.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

fn effective_nfo_provider_ids(
    existing_row: &MediaItemRow,
    merged: &MetadataResult,
) -> (
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
) {
    if json_has_locked_field(&existing_row.locked_fields, "ProviderIds") {
        let stored = provider_ids_json_to_map(&existing_row.provider_ids);
        return (
            stored.get("Tmdb").cloned(),
            stored.get("Imdb").cloned(),
            stored.get("Tvdb").cloned(),
            stored.get("Bangumi").cloned(),
        );
    }
    (
        merged.provider_ids.get("Tmdb").cloned(),
        merged.provider_ids.get("Imdb").cloned(),
        merged.provider_ids.get("Tvdb").cloned(),
        merged.provider_ids.get("Bangumi").cloned(),
    )
}

fn locked_runtime_minutes(run_time_ticks: Option<i64>) -> Option<i32> {
    run_time_ticks
        .filter(|&ticks| ticks > 0)
        .and_then(|ticks| i32::try_from(ticks / 600_000_000).ok())
        .filter(|&minutes| minutes > 0)
}

fn choose_locked<T>(
    locked_fields: &serde_json::Value,
    field: &str,
    existing: impl FnOnce() -> T,
    incoming: impl FnOnce() -> T,
) -> T {
    if json_has_locked_field(locked_fields, field) {
        existing()
    } else {
        incoming()
    }
}

/// Build NFO writeback data from the post-lock effective metadata so DB-locked
/// fields are never overwritten on disk by rejected scraped candidates, while
/// keeping DB-only locks out of disk `<lockedfields>`.
pub(super) fn build_effective_nfo_data(
    existing_row: &MediaItemRow,
    merged: &MetadataResult,
    update: &MediaItemUpdate,
    item_type: &str,
) -> NfoWriteData {
    let locked = &existing_row.locked_fields;
    let (directors, writers, actors) = choose_locked(
        locked,
        "Cast",
        || nfo_people_from_row(&existing_row.people),
        || nfo_people_from_meta(merged),
    );
    let (tmdb_id, imdb_id, tvdb_id, bangumi_id) = effective_nfo_provider_ids(existing_row, merged);
    let (collection_name, collection_tmdb_id) = choose_locked(
        locked,
        "Collection",
        || {
            (
                existing_row.tmdb_collection_name.clone(),
                existing_row.tmdb_collection_id.clone(),
            )
        },
        || {
            (
                update
                    .tmdb_collection_name
                    .clone()
                    .or_else(|| merged.collection_name.clone()),
                update
                    .tmdb_collection_id
                    .clone()
                    .or_else(|| merged.collection_id.clone()),
            )
        },
    );
    let status = choose_locked(
        locked,
        "Status",
        || {
            existing_row
                .extra_data
                .get("Status")
                .and_then(serde_json::Value::as_str)
                .and_then(non_empty_string)
        },
        || {
            update
                .extra_data
                .as_ref()
                .and_then(|v| v.get("Status"))
                .and_then(serde_json::Value::as_str)
                .and_then(non_empty_string)
                .or_else(|| merged.status.clone())
        },
    );
    let countries = choose_locked(
        locked,
        "ProductionLocations",
        || {
            existing_row
                .extra_data
                .get("ProductionLocations")
                .map(json_string_vec)
                .unwrap_or_default()
        },
        || merged.production_locations.clone(),
    );
    let season = match item_type {
        "Season" => choose_locked(
            locked,
            "IndexNumber",
            || existing_row.index_number,
            || merged.season_number,
        ),
        "Episode" => choose_locked(
            locked,
            "ParentIndexNumber",
            || existing_row.parent_index_number,
            || merged.season_number,
        ),
        _ => merged.season_number,
    };
    let episode = if item_type == "Episode" {
        choose_locked(
            locked,
            "IndexNumber",
            || existing_row.index_number,
            || merged.episode_number,
        )
    } else {
        merged.episode_number
    };

    NfoWriteData {
        item_type: nfo_root_type(item_type),
        title: choose_locked(
            locked,
            "Name",
            || non_empty_string(&existing_row.name),
            || update.name.clone().or_else(|| merged.title.clone()),
        ),
        original_title: choose_locked(
            locked,
            "OriginalTitle",
            || existing_row.original_title.clone(),
            || {
                update
                    .original_title
                    .clone()
                    .or_else(|| merged.original_title.clone())
            },
        ),
        sort_title: choose_locked(
            locked,
            "SortName",
            || existing_row.sort_name.clone(),
            || merged.sort_title.clone(),
        ),
        year: choose_locked(
            locked,
            "ProductionYear",
            || existing_row.production_year,
            || update.production_year.or(merged.year),
        ),
        plot: choose_locked(
            locked,
            "Overview",
            || existing_row.overview.clone(),
            || update.overview.clone().or_else(|| merged.overview.clone()),
        ),
        tagline: choose_locked(
            locked,
            "Tagline",
            || existing_row.tagline.clone(),
            || update.tagline.clone().or_else(|| merged.tagline.clone()),
        ),
        rating: choose_locked(
            locked,
            "CommunityRating",
            || existing_row.community_rating,
            || update.community_rating.or(merged.community_rating),
        ),
        mpaa: choose_locked(
            locked,
            "OfficialRating",
            || existing_row.official_rating.clone(),
            || {
                update
                    .official_rating
                    .clone()
                    .or_else(|| merged.official_rating.clone())
            },
        ),
        runtime: choose_locked(
            locked,
            "Runtime",
            || locked_runtime_minutes(existing_row.run_time_ticks),
            || merged.runtime_minutes,
        ),
        genres: choose_locked(
            locked,
            "Genres",
            || json_string_vec(&existing_row.genres),
            || merged.genres.clone(),
        ),
        tags: choose_locked(
            locked,
            "Tags",
            || json_string_vec(&existing_row.tags),
            || merged.tags.clone(),
        ),
        studios: choose_locked(
            locked,
            "Studios",
            || json_string_vec(&existing_row.studios),
            || merged.studios.clone(),
        ),
        countries,
        collection_name,
        collection_tmdb_id,
        directors,
        writers,
        actors,
        premiered: choose_locked(
            locked,
            "PremiereDate",
            || {
                existing_row
                    .premiere_date
                    .map(|dt| dt.format("%Y-%m-%d").to_string())
            },
            || merged.premiere_date.clone(),
        ),
        status,
        tmdb_id,
        imdb_id,
        tvdb_id,
        bangumi_id,
        season,
        episode,
    }
}

/// 从合并后的 MetadataResult 构建 NfoWriteData
#[cfg(test)]
pub(super) fn build_nfo_data(meta: &MetadataResult, item_type: &str) -> NfoWriteData {
    let (directors, writers, actors) = nfo_people_from_meta(meta);

    NfoWriteData {
        item_type: nfo_root_type(item_type),
        title: meta.title.clone(),
        original_title: meta.original_title.clone(),
        sort_title: meta.sort_title.clone(),
        year: meta.year,
        plot: meta.overview.clone(),
        tagline: meta.tagline.clone(),
        rating: meta.community_rating,
        mpaa: meta.official_rating.clone(),
        runtime: meta.runtime_minutes,
        genres: meta.genres.clone(),
        tags: meta.tags.clone(),
        studios: meta.studios.clone(),
        countries: meta.production_locations.clone(),
        collection_name: meta.collection_name.clone(),
        collection_tmdb_id: meta.collection_id.clone(),
        directors,
        writers,
        actors,
        premiered: meta.premiere_date.clone(),
        status: meta.status.clone(),
        tmdb_id: meta.provider_ids.get("Tmdb").cloned(),
        imdb_id: meta.provider_ids.get("Imdb").cloned(),
        tvdb_id: meta.provider_ids.get("Tvdb").cloned(),
        bangumi_id: meta.provider_ids.get("Bangumi").cloned(),
        season: meta.season_number,
        episode: meta.episode_number,
    }
}

#[cfg(test)]
mod nfo_unit_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn choose_locked_evaluates_only_selected_branch() {
        let existing_calls = AtomicUsize::new(0);
        let incoming_calls = AtomicUsize::new(0);

        let unlocked = choose_locked(
            &serde_json::json!(["Overview"]),
            "Cast",
            || {
                existing_calls.fetch_add(1, Ordering::Relaxed);
                "existing"
            },
            || {
                incoming_calls.fetch_add(1, Ordering::Relaxed);
                "incoming"
            },
        );
        assert_eq!(unlocked, "incoming");
        assert_eq!(existing_calls.load(Ordering::Relaxed), 0);
        assert_eq!(incoming_calls.load(Ordering::Relaxed), 1);

        let locked_by_alias = choose_locked(
            &serde_json::json!(["Actor"]),
            "Cast",
            || {
                existing_calls.fetch_add(1, Ordering::Relaxed);
                "existing"
            },
            || {
                incoming_calls.fetch_add(1, Ordering::Relaxed);
                "incoming"
            },
        );
        assert_eq!(locked_by_alias, "existing");
        assert_eq!(existing_calls.load(Ordering::Relaxed), 1);
        assert_eq!(incoming_calls.load(Ordering::Relaxed), 1);
    }
}
