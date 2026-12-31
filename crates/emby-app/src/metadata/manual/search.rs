use super::*;
use emby_dto::admin::IdentificationPreview;
use emby_scanner::naming::{parse_episode_name_for_path, parse_season_directory};
use emby_scraping::identify::ManualProviderIds;
use emby_scraping::scraper::clean_title_and_year;
use std::path::Path;

impl Metadata {
    pub async fn identification_preview(
        &self,
        user: Uuid,
        id: i64,
    ) -> AppResult<Option<IdentificationPreview>> {
        let access = emby_catalog::access::AccessService {
            db: &self.db,
            authorization: &self.authorization,
        };
        let fields = emby_db::repo::items::MediaItemFields {
            provider_ids: true,
            locked_fields: true,
            ..emby_db::repo::items::MediaItemFields::ACCESS
        };
        let Some(row) = emby_catalog::access::item_if_accessible(access, user, id, fields).await?
        else {
            return Ok(None);
        };
        let mut preview = IdentificationPreview {
            id: row.id.to_string(),
            item_type: row.r#type,
            name: row.name,
            production_year: row.production_year,
            index_number: row.index_number,
            parent_index_number: row.parent_index_number,
            provider_ids: serde_json::from_value(row.provider_ids).map_err(|e| {
                AppError::InternalError(format!("Invalid ProviderIds for {id}: {e}"))
            })?,
            lock_data: row.is_locked,
            locked_fields: serde_json::from_value(row.locked_fields).map_err(|e| {
                AppError::InternalError(format!("Invalid LockedFields for {id}: {e}"))
            })?,
            file_name: None,
            parsed_year: None,
            parsed_season: None,
            parsed_episode: None,
        };
        if let Some(path) = row.path {
            read_filename_evidence(&mut preview, Path::new(&path.replace('\\', "/")));
        }
        Ok(Some(preview))
    }
}

pub(super) fn read_filename_evidence(preview: &mut IdentificationPreview, path: &Path) {
    let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
        return;
    };
    preview.file_name = Some(name.to_owned());
    let stem = match preview.item_type.as_str() {
        "Series" | "Season" => name,
        _ => path.file_stem().and_then(|s| s.to_str()).unwrap_or(name),
    };
    preview.parsed_year = clean_title_and_year(stem).1;
    match preview.item_type.as_str() {
        "Episode" => {
            let parsed = parse_episode_name_for_path(stem, path, &[]);
            preview.parsed_year = parsed.year.or(preview.parsed_year);
            preview.parsed_season = parsed.season_number;
            preview.parsed_episode = parsed.episode_number;
        }
        "Season" => preview.parsed_season = parse_season_directory(name),
        _ => {}
    }
}

pub async fn search_remote(state: Metadata, body: Value, item_type: &str) -> AppResult<Value> {
    let search_info = body.get("SearchInfo").or_else(|| body.get("searchInfo"));
    let name = search_info
        .and_then(|s| s.get("Name").or_else(|| s.get("name")))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .unwrap_or("")
        .to_string();
    let year = search_info
        .and_then(|s| s.get("Year").or_else(|| s.get("year")))
        .and_then(|v| v.as_i64())
        .and_then(|year| i32::try_from(year).ok());
    let provider_ids: std::collections::HashMap<String, String> = search_info
        .and_then(|s| s.get("ProviderIds").or_else(|| s.get("providerIds")))
        .and_then(Value::as_object)
        .map(|obj| {
            obj.iter()
                .filter_map(|(k, v)| {
                    let val = v.as_str()?.trim();
                    (!val.is_empty()).then(|| (k.clone(), val.to_string()))
                })
                .collect()
        })
        .unwrap_or_default();
    let search_provider_filter = body
        .get("SearchProviderName")
        .or_else(|| body.get("searchProviderName"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());

    if name.is_empty() && provider_ids.is_empty() {
        return Ok(json!([]));
    }

    let opts = if item_type.eq_ignore_ascii_case("BoxSet") {
        Value::Null
    } else {
        search_library_options(&state, &body, search_info, item_type).await?
    };
    let items = emby_scraping::search::search(
        &state.service,
        item_type,
        name,
        year,
        provider_ids,
        search_provider_filter,
        &opts,
    )
    .await?;
    Ok(Value::Array(
        items
            .into_iter()
            .map(|result| remote_search_result_json(result, item_type))
            .collect(),
    ))
}

pub(super) fn remote_search_result_json(result: MetadataSearchResult, item_type: &str) -> Value {
    let mut item = json!({
        "Name": result.name,
        "ImageUrl": result.image_url,
        "SearchProviderName": result.provider_name,
        "Artists": [],
        "ProviderIds": result.provider_ids,
    });
    if !matches!(item_type, "Person" | "BoxSet")
        && let Some(overview) = result.overview
    {
        item["Overview"] = json!(overview);
    }
    if !matches!(item_type, "Person" | "BoxSet") {
        item["ProductionYear"] = json!(result.year);
        item["PremiereDate"] = json!(result.premiere_date);
    }
    item
}

pub(super) async fn search_library_options(
    state: &Metadata,
    body: &Value,
    search_info: Option<&Value>,
    item_type: &str,
) -> AppResult<serde_json::Value> {
    for source in [Some(body), search_info].into_iter().flatten() {
        for key in ["ItemId", "itemId", "Id", "id", "ParentId", "parentId"] {
            let Some(id) = source.get(key).and_then(|v| {
                v.as_i64()
                    .filter(|id| *id > 0 && !matches!(id, 1..=3))
                    .or_else(|| v.as_str().and_then(parse_media_id))
            }) else {
                continue;
            };
            if let Some(options) = item_library_options(&state.db, id).await? {
                return Ok(options);
            }
        }
    }

    Ok(json!({
        "TypeOptions": [{
            "Type": item_type,
            "MetadataFetchers": ["TheMovieDb"],
            "MetadataFetcherOrder": [],
            "ImageFetchers": ["TheMovieDb"],
            "ImageFetcherOrder": [],
            "ImageOptions": []
        }],
        "DisabledLocalMetadataReaders": [],
        "MetadataSavers": []
    }))
}

fn normalize_manual_id(provider: &str, id: &str) -> AppResult<String> {
    let invalid = || AppError::ValidationError(format!("Invalid {provider} ID"));
    if provider != "Imdb" {
        return emby_metadata::merge::is_numeric_provider_id(id)
            .then(|| id.trim_start_matches('0').to_owned())
            .ok_or_else(invalid);
    }
    let normalized = id.to_ascii_lowercase();
    let digits = normalized.strip_prefix("tt").ok_or_else(invalid)?;
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(invalid());
    }
    Ok(normalized)
}

/// Only direct identities trusted by the canonical resolver can authorize a
/// reset. Auxiliary keys such as TmdbSeries cannot identify an item alone.
pub(super) fn normalize_manual_identification_provider_ids(
    provider_ids: &Value,
) -> AppResult<ManualProviderIds> {
    let ids = provider_ids
        .as_object()
        .ok_or_else(|| AppError::ValidationError("ProviderIds must be an object".into()))?;
    let mut normalized = ManualProviderIds::new();
    for (key, value) in ids {
        let id = value
            .as_str()
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .ok_or_else(|| {
                AppError::ValidationError("ProviderIds values must be non-empty strings".into())
            })?;
        let Some(provider) = [
            "Tmdb",
            "Tvdb",
            "Imdb",
            "Bangumi",
            "TmdbCollection",
            "TmdbSeries",
            "TvdbSeries",
            "TvdbPerson",
            "Douban",
        ]
        .into_iter()
        .find(|name| key.trim().eq_ignore_ascii_case(name)) else {
            continue;
        };
        let id = normalize_manual_id(provider, id)?;
        if !matches!(
            provider,
            "Tmdb" | "Tvdb" | "Imdb" | "Bangumi" | "TmdbCollection"
        ) {
            continue;
        }
        if normalized.insert(provider, id).is_some() {
            return Err(AppError::ValidationError(format!(
                "Duplicate {provider} ID"
            )));
        }
    }
    if normalized.is_empty() {
        return Err(AppError::ValidationError(
            "ProviderIds must include a supported direct ID".into(),
        ));
    }
    Ok(normalized)
}

/// The collection fetcher uses Tmdb on disk. A collection ID cannot
/// authorize an item reset, even when the client supplies a valid number.
pub(super) fn manual_ids_for_target(
    mut ids: ManualProviderIds,
    collection: bool,
) -> AppResult<ManualProviderIds> {
    let collection_id = ids.remove("TmdbCollection");
    if !collection {
        return (!ids.is_empty()).then_some(ids).ok_or_else(|| {
            AppError::ValidationError("A Tmdb, Tvdb, Imdb or Bangumi item ID is required".into())
        });
    }
    match (ids.get("Tmdb"), collection_id) {
        (Some(id), Some(alias)) if *id != alias => Err(AppError::ValidationError(
            "Conflicting collection IDs".into(),
        )),
        (Some(_), _) => Ok(ids),
        (None, Some(id)) => {
            ids.insert("Tmdb", id);
            Ok(ids)
        }
        (None, None) => Err(AppError::ValidationError(
            "A Tmdb collection ID is required".into(),
        )),
    }
}

const APPLY_REFRESH_PERMIT_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

async fn acquire_apply_refresh_permit(
    semaphore: &Arc<tokio::sync::Semaphore>,
    wait: std::time::Duration,
) -> AppResult<tokio::sync::OwnedSemaphorePermit> {
    if let Ok(permit) = Arc::clone(semaphore).try_acquire_owned() {
        return Ok(permit);
    }
    match tokio::time::timeout(wait, Arc::clone(semaphore).acquire_owned()).await {
        Ok(Ok(permit)) => Ok(permit),
        Ok(Err(_)) | Err(_) => Err(AppError::ServiceUnavailable(
            "Metadata refresh queue is busy; please retry".into(),
        )),
    }
}

pub async fn apply(
    state: Metadata,
    item_id: i64,
    body: Value,
    replace_images: bool,
) -> AppResult<bool> {
    let provider_ids = normalize_manual_identification_provider_ids(
        body.get("ProviderIds")
            .or_else(|| body.get("providerIds"))
            .unwrap_or(&Value::Null),
    )?;

    let Some(refresh_claim) = state.try_claim_metadata_refresh(item_id) else {
        return Ok(false);
    };
    let collection = emby_db::repo::collections::get_by_id(&state.db, item_id).await?;
    let provider_ids = manual_ids_for_target(provider_ids, collection.is_some())?;
    match collection {
        Some(collection) if collection.is_locked => return Ok(true),
        Some(mut collection) => {
            collection.provider_ids = json!(provider_ids);
            refresh_collection(state, collection, replace_images, refresh_claim, true).await?;
            return Ok(true);
        }
        None => {}
    }

    // Acquire the same refresh budget before the per-version guard as in a
    // recursive refresh, bounded so saturated background refreshes reject with
    // 503 ServiceUnavailable before any identity mutation.
    let permit =
        acquire_apply_refresh_permit(&state.metadata_refresh_semaphore, APPLY_REFRESH_PERMIT_WAIT)
            .await?;
    let service = state.service.clone();
    state
        .start_refresh(
            refresh_claim,
            async move {
                let job = service
                    .identify(item_id, &body, provider_ids, replace_images)
                    .await?;
                Ok(job.map(|job| (permit, job)))
            },
            move |state, (permit, job)| async move {
                let _permit = permit;
                // The request was made against the original ID, even when a
                // synthetic series was merged into a different surviving ID.
                match job.complete(&state.service).await {
                    Ok(updated) => broadcast_refresh_success(&state, item_id, &updated),
                    Err(error) => broadcast_refresh_failure(&state, item_id, &error),
                }
            },
        )
        .await?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn apply_refresh_permit_rejects_with_service_unavailable_when_saturated() -> AppResult<()>
    {
        let sem = Arc::new(tokio::sync::Semaphore::new(2));
        let p1 = acquire_apply_refresh_permit(&sem, Duration::ZERO).await?;
        let p2 = acquire_apply_refresh_permit(&sem, Duration::ZERO).await?;

        tokio::time::pause();
        let err = acquire_apply_refresh_permit(&sem, APPLY_REFRESH_PERMIT_WAIT).await;
        assert!(
            matches!(err, Err(AppError::ServiceUnavailable(_))),
            "expected ServiceUnavailable, got {err:?}"
        );

        drop(p1);
        let p3 = acquire_apply_refresh_permit(&sem, Duration::ZERO).await?;
        drop(p2);
        drop(p3);
        Ok(())
    }
}
