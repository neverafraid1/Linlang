use super::*;
use emby_scraping::identify::ManualProviderIds;

pub(super) async fn search_remote_handler(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Json(body): Json<Value>,
    item_type: &str,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    search_remote(state, body, item_type).await
}

pub(super) async fn search_empty(
    Extension(auth): Extension<AuthenticatedUser>,
    Json(_body): Json<Value>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    Ok(Json(json!([])))
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct RemoteSearchImageQuery {
    pub(super) image_url: Option<String>,
    #[allow(dead_code)]
    pub(super) provider_name: Option<String>,
}

pub(super) async fn get_remote_search_image(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<RemoteSearchImageQuery>,
) -> Response {
    if let Err(error) = require_admin(&auth) {
        return error.into_response();
    }
    let url = match q.image_url {
        Some(url) if !url.trim().is_empty() => url,
        _ => return (StatusCode::BAD_REQUEST, "ImageUrl required").into_response(),
    };
    crate::artwork::proxy_remote_image_response(&state, &url).await
}

pub(super) async fn search_remote(
    state: ApiState,
    body: Value,
    item_type: &str,
) -> ApiResult<Json<Value>> {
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
        return Ok(Json(json!([])));
    }

    let opts = if item_type.eq_ignore_ascii_case("BoxSet") {
        Value::Null
    } else {
        search_library_options(&state, &body, search_info, item_type).await?
    };
    let items = emby_scraping::search::search(
        &state.scraping(),
        item_type,
        name,
        year,
        provider_ids,
        search_provider_filter,
        &opts,
    )
    .await?;
    Ok(Json(Value::Array(
        items
            .into_iter()
            .map(|result| remote_search_result_json(result, item_type))
            .collect(),
    )))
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
    state: &ApiState,
    body: &Value,
    search_info: Option<&Value>,
    item_type: &str,
) -> ApiResult<serde_json::Value> {
    for source in [Some(body), search_info].into_iter().flatten() {
        for key in ["ItemId", "itemId", "Id", "id", "ParentId", "parentId"] {
            let Some(id) = source.get(key).and_then(|v| {
                v.as_i64()
                    .filter(|id| *id > 0 && !matches!(id, 1..=3))
                    .or_else(|| v.as_str().and_then(parse_media_id))
            }) else {
                continue;
            };
            if let Some(row) = emby_db::repo::items::get_by_id(&state.db, id).await? {
                return Ok(item_library_options(&state.db, row.id).await?);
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

fn normalize_manual_id(provider: &str, id: &str) -> ApiResult<String> {
    let invalid = || ApiError::ValidationError(format!("Invalid {provider} ID"));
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
) -> ApiResult<ManualProviderIds> {
    let ids = provider_ids
        .as_object()
        .ok_or_else(|| ApiError::ValidationError("ProviderIds must be an object".into()))?;
    let mut normalized = ManualProviderIds::new();
    for (key, value) in ids {
        let id = value
            .as_str()
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .ok_or_else(|| {
                ApiError::ValidationError("ProviderIds values must be non-empty strings".into())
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
            return Err(ApiError::ValidationError(format!(
                "Duplicate {provider} ID"
            )));
        }
    }
    if normalized.is_empty() {
        return Err(ApiError::ValidationError(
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
) -> ApiResult<ManualProviderIds> {
    let collection_id = ids.remove("TmdbCollection");
    if !collection {
        return (!ids.is_empty()).then_some(ids).ok_or_else(|| {
            ApiError::ValidationError("A Tmdb, Tvdb, Imdb or Bangumi item ID is required".into())
        });
    }
    match (ids.get("Tmdb"), collection_id) {
        (Some(id), Some(alias)) if *id != alias => Err(ApiError::ValidationError(
            "Conflicting collection IDs".into(),
        )),
        (Some(_), _) => Ok(ids),
        (None, Some(id)) => {
            ids.insert("Tmdb", id);
            Ok(ids)
        }
        (None, None) => Err(ApiError::ValidationError(
            "A Tmdb collection ID is required".into(),
        )),
    }
}

pub(super) async fn apply_search_result(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(q): Query<ApplySearchQuery>,
    Json(body): Json<Value>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    let item_id = parse_metadata_apply_resource_id(&id)?;
    let provider_ids = normalize_manual_identification_provider_ids(
        body.get("ProviderIds")
            .or_else(|| body.get("providerIds"))
            .unwrap_or(&Value::Null),
    )?;

    let Some(refresh_claim) = state.try_claim_metadata_refresh(item_id) else {
        return Ok(StatusCode::CONFLICT);
    };
    let collection = emby_db::repo::collections::get_by_id(&state.db, item_id).await?;
    let provider_ids = manual_ids_for_target(provider_ids, collection.is_some())?;
    match collection {
        Some(collection) if collection.is_locked => return Ok(StatusCode::NO_CONTENT),
        Some(mut collection) => {
            collection.provider_ids = json!(provider_ids);
            emby_db::repo::collections::update_manual_metadata(
                &state.db,
                item_id,
                None,
                None,
                false,
                Some(&collection.provider_ids),
                None,
            )
            .await?;
            state.media_cache.invalidate_media_read_cache().await;
            refresh_collection(
                state,
                collection,
                q.replace_all_images.unwrap_or(false),
                refresh_claim,
            )
            .await?;
            return Ok(StatusCode::NO_CONTENT);
        }
        None => {}
    }

    // Acquire the refresh semaphore permit strictly before `VERSION_LOCKS` to
    // match recursive Series refresh lock ordering, then hold the per-version
    // scrape lock across DB re-identification + remote scrape so an in-flight
    // background auto-scrape cannot overwrite manual user Identify.
    let refresh_permit = state.acquire_metadata_refresh_permit().await?;

    let service = state.scraping();
    let Some(job) = service
        .identify(
            item_id,
            &body,
            provider_ids,
            q.replace_all_images.unwrap_or(false),
        )
        .await?
    else {
        return Ok(StatusCode::NO_CONTENT);
    };
    tokio::spawn(async move {
        let _refresh_claim = refresh_claim;
        let _refresh_permit = refresh_permit;
        let id = job.item_id();
        match job.complete(&service).await {
            Ok(updated) => broadcast_refresh_success(&state, id, &updated),
            Err(error) => broadcast_refresh_failure(&state, id, &error),
        }
    });
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct ApplySearchQuery {
    pub(super) replace_all_images: Option<bool>,
}
