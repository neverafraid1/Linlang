use super::*;
use crate::image_store::remove_unreferenced_image_paths;
use emby_db::repo::people as people_repo;

pub(super) struct CachedPerson {
    pub(super) identity: String,
    pub(super) id: Option<i64>,
    pub(super) tag: Option<String>,
    pub(super) completed: bool,
}

pub(super) type PersonImportCache = HashMap<String, CachedPerson>;

pub(super) fn uncached_people<'a>(
    source_items: impl IntoIterator<Item = &'a Value>,
    cache: &PersonImportCache,
) -> HashMap<String, &'a Value> {
    let mut missing = HashMap::new();
    for item in source_items {
        for person in item
            .get("People")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            if let Some(id) = string_field(person, "Id")
                && !cache.get(&id).is_some_and(|p| p.completed)
            {
                missing.entry(id).or_insert(person);
            }
        }
    }
    missing
}

// Only a missing path or a non-file permits clearing a persisted image.
// Propagate other errors so a transient storage outage preserves the reference.
async fn person_image_exists(name: &str, path: &str) -> AppResult<bool> {
    match tokio::fs::metadata(path).await {
        Ok(metadata) => Ok(metadata.is_file()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => {
            tracing::warn!(
                person = %name,
                path,
                kind = ?error.kind(),
                %error,
                "Person local image path temporarily unavailable during Emby import; preserving database reference"
            );
            Err(AppError::IoError(error))
        }
    }
}

pub(super) async fn prepare_people(
    state: &MigrationService,
    source: &SourceEmby,
    source_people: HashMap<String, &Value>,
    source_server_id: &str,
    cache: &mut PersonImportCache,
    cancel_rx: &mut ImportCancellation,
) -> AppResult<()> {
    let mut first_error = None;
    let missing: Vec<_> = source_people.into_iter().collect();
    for batch in missing.chunks(PERSON_BATCH_SIZE) {
        let ids: Vec<_> = batch.iter().map(|(id, _)| id.as_str()).collect();
        // Do not silently turn a transient source error into permanently
        // incomplete actor records. The caller can continue importing media,
        // while a later batch or rerun gets a clean chance to retry people.
        let Some(details) = until_cancelled(cancel_rx, source.people_by_ids(&ids))
            .await
            .transpose()?
        else {
            return Ok(());
        };
        let mut details_by_id: HashMap<String, Value> = details
            .into_iter()
            .filter_map(|value| string_field(&value, "Id").map(|id| (id, value)))
            .collect();
        let mut staged = Vec::with_capacity(batch.len());
        let mut stubs = Vec::with_capacity(batch.len());
        for (source_id, fallback) in batch {
            // One missing person must not discard resolved biographies needed
            // by unrelated titles on the same source page.
            let Some(detail) = details_by_id.remove(source_id) else {
                first_error.get_or_insert_with(|| {
                    AppError::BadGateway(format!("源 Emby 人物资料缺失（Id={source_id}）"))
                });
                continue;
            };
            let name = string_field(&detail, "Name")
                .or_else(|| string_field(fallback, "Name"))
                .ok_or_else(|| AppError::BadGateway("源 Emby 人物资料缺少姓名".into()))?;
            let provider_ids = detail
                .get("ProviderIds")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let identity = person_identity(&provider_ids, source_server_id, source_id)?;
            stubs.push(PersonStub {
                identity_key: identity,
                name,
                provider_ids,
                image_url: None,
            });
            staged.push((source_id.clone(), detail));
        }
        if stubs.is_empty() {
            continue;
        }
        let rows = people_repo::upsert_import_stubs(&state.db, &mut stubs).await?;
        let rows = rows
            .into_iter()
            .map(|row| (row.identity_key.clone(), row))
            .collect::<HashMap<_, _>>();
        for ((source_id, _), stub) in staged.iter().zip(&stubs) {
            let row = rows.get(&stub.identity_key);
            cache.insert(
                source_id.clone(),
                CachedPerson {
                    identity: stub.identity_key.clone(),
                    id: row.map(|r| r.id),
                    tag: row
                        .and_then(|r| r.primary_image_tag.clone())
                        .filter(|tag| !tag.is_empty()),
                    completed: false,
                },
            );
        }
        let completed = futures_util::stream::iter(staged.into_iter().zip(stubs).map(
            |((source_id, detail), stub)| {
                let PersonStub {
                    identity_key: identity,
                    name,
                    provider_ids,
                    ..
                } = stub;
                let state = state.clone();
                let source = source.clone();
                let row = rows.get(&identity).cloned();
                let mut cancel_rx = cancel_rx.clone();
                async move {
                    if is_cancelled(&cancel_rx) {
                        return Ok((source_id, None, false));
                    }
                    let overview = string_field(&detail, "Overview")
                        .or_else(|| row.as_ref().and_then(|row| row.overview.clone()));
                    let external_urls = detail
                        .get("ExternalUrls")
                        .filter(|value| value.as_array().is_some_and(|items| !items.is_empty()))
                        .cloned()
                        .or_else(|| row.as_ref().map(|row| row.external_urls.clone()))
                        .unwrap_or_else(|| json!([]));
                    let mut image_path = None;
                    let mut image_tag = None;
                    let has_primary_image = detail
                        .get("ImageTags")
                        .and_then(|value| value.get("Primary"))
                        .and_then(Value::as_str)
                        .or_else(|| detail.get("PrimaryImageTag").and_then(Value::as_str))
                        .is_some_and(|tag| !tag.is_empty());
                    let mut cleared_missing_image = false;
                    let reusable_local_image = if let Some(row) = &row
                        && let (Some(path), Some(tag)) =
                            (row.image_path.as_deref(), row.primary_image_tag.as_deref())
                    {
                        if person_image_exists(&name, path).await? {
                            Some((path.to_owned(), tag.to_owned()))
                        } else {
                            cleared_missing_image = people_repo::clear_missing_local_image(
                                &state.db,
                                &identity,
                                path,
                                row.date_modified,
                            )
                            .await?;
                            None
                        }
                    } else {
                        None
                    };
                    if let Some((path, tag)) = reusable_local_image {
                        // People are canonical across libraries. Reuse artwork
                        // imported by an earlier title instead of downloading
                        // the same actor image for every migration run.
                        image_path = Some(path);
                        image_tag = Some(tag);
                    } else if has_primary_image && row.is_some() {
                        let download = source.image("Items", &source_id, "Primary", 0);
                        let Some(image) = until_cancelled(&mut cancel_rx, download).await else {
                            return Ok((source_id, None, false));
                        };
                        match image {
                            Ok(Some(image)) => match save_person_image(&state, image).await {
                                Ok(saved) => {
                                    image_path = Some(saved.0);
                                    image_tag = Some(saved.1);
                                }
                                Err(error) => tracing::warn!(
                                    person = %name,
                                    %error,
                                    "Cannot store imported person image"
                                ),
                            },
                            Ok(None) => {}
                            // Older Emby databases can advertise a person
                            // image in one query while the image route itself
                            // crashes with HTTP 500 for the stale record. The
                            // biography and credits are still valid, so keep
                            // importing the person and let a later run retry
                            // the optional artwork without flooding WARN logs.
                            Err(error) => tracing::debug!(
                                person = %name,
                                source_person_id = %source_id,
                                %error,
                                "Source Emby person image is unavailable"
                            ),
                        }
                    }
                    let premiere_date = date_field(&detail, "PremiereDate")
                        .or_else(|| row.as_ref().and_then(|row| row.premiere_date));
                    let production_locations = detail
                        .get("ProductionLocations")
                        .filter(|value| value.as_array().is_some_and(|items| !items.is_empty()))
                        .cloned()
                        .or_else(|| row.as_ref().map(|row| row.production_locations.clone()))
                        .unwrap_or_else(|| json!([]));
                    // The batch upsert has already resolved and attached provider IDs.
                    // A cold rerun must not restart the refresh schedule for each actor.
                    // An outstanding refresh claim still needs to be superseded.
                    let current = row.as_ref().is_some_and(|r| {
                        r.metadata_refreshed_at.is_some()
                            && r.metadata_refresh_attempted_at <= r.metadata_refreshed_at
                            && r.name == name.trim()
                            && r.overview == overview
                            && r.external_urls == external_urls
                            && r.premiere_date == premiere_date
                            && r.production_locations == production_locations
                            && image_path
                                .as_ref()
                                .is_none_or(|p| Some(p) == r.image_path.as_ref())
                            && image_tag
                                .as_ref()
                                .is_none_or(|t| Some(t) == r.primary_image_tag.as_ref())
                            && !cleared_missing_image
                    });
                    if !current {
                        people_repo::complete_metadata_refresh(
                            &state.db,
                            &identity,
                            &name,
                            overview.as_deref(),
                            &provider_ids,
                            &external_urls,
                            premiere_date,
                            &production_locations,
                            None,
                            image_path.as_deref(),
                            image_tag.as_deref(),
                        )
                        .await?;
                    }
                    if let (Some(row), Some(new_path)) = (&row, image_path.as_deref())
                        && row
                            .image_path
                            .as_deref()
                            .is_some_and(|old_path| old_path != new_path)
                        && let Some(old_path) = row.image_path.clone()
                    {
                        remove_unreferenced_image_paths(&state.images, &[old_path]).await;
                    }
                    let complete = row.is_some() && (!has_primary_image || image_tag.is_some());
                    let final_tag = image_tag.or_else(|| {
                        (!cleared_missing_image)
                            .then(|| row.and_then(|r| r.primary_image_tag))
                            .flatten()
                    });
                    Ok::<_, AppError>((source_id, final_tag, complete))
                }
            },
        ))
        .buffer_unordered(IMPORT_IMAGE_CONCURRENCY)
        .collect::<Vec<_>>()
        .await;
        for result in completed {
            match result {
                Ok((source_id, final_tag, complete)) => {
                    if let Some(person) = cache.get_mut(&source_id) {
                        person.tag = final_tag.filter(|t| !t.is_empty());
                        person.completed = complete;
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, "Emby import person sync failed");
                    first_error.get_or_insert(error);
                }
            }
        }
    }
    first_error.map_or(Ok(()), Err)
}

/// Only an explicit, completely resolved cast may replace the current credits.
/// A missing cache entry follows a reported failure in prepare_people. A failed
/// portrait download, by contrast, does not invalidate an established identity.
pub(super) fn normalized_people(
    item: &Value,
    source_server_id: &str,
    cache: &PersonImportCache,
) -> AppResult<Option<Value>> {
    let Some(people) = item.get("People") else {
        return Ok(None);
    };
    let people = people
        .as_array()
        .ok_or_else(|| AppError::BadGateway("源 Emby 的 People 必须为数组".into()))?;
    let mut credits = Vec::with_capacity(people.len());
    for (index, person) in people.iter().enumerate() {
        let name = string_field(person, "Name")
            .ok_or_else(|| AppError::BadGateway("源 Emby 署名缺少姓名".into()))?;
        let source_id = string_field(person, "Id");
        let cached = match source_id.as_deref() {
            Some(id) => {
                let Some(person) = cache.get(id) else {
                    return Ok(None);
                };
                Some(person)
            }
            None if person.get("Id").is_none() => None,
            None => return Err(AppError::BadGateway("源 Emby 署名 Id 无效".into())),
        };
        let identity = match cached {
            Some(p) => p.identity.clone(),
            None => person_identity(&person["ProviderIds"], source_server_id, "")?,
        };
        let mut credit = json!({
            "Id": identity,
            "Name": name,
            "Role": string_field(person, "Role").unwrap_or_default(),
            "Type": string_field(person, "Type").unwrap_or_default(),
            "SortOrder": i32_field(person, "SortOrder").unwrap_or(index as i32),
        });
        if let Some(person_id) = cached.and_then(|p| p.id) {
            credit["PublicId"] = json!(person_id.to_string());
        }
        if let Some(tag) = cached.and_then(|p| p.tag.as_deref()) {
            credit["PrimaryImageTag"] = json!(tag);
        }
        credits.push(credit);
    }
    Ok(Some(Value::Array(credits)))
}

pub fn person_identity(
    provider_ids: &Value,
    source_server_id: &str,
    source_id: &str,
) -> AppResult<String> {
    provider_id(provider_ids, "Tmdb")
        .map(|id| format!("tmdb-person-{id}"))
        .or_else(|| {
            provider_id(provider_ids, "TvdbPerson")
                .or_else(|| provider_id(provider_ids, "Tvdb"))
                .map(|id| format!("tvdb-person-{id}"))
        })
        .or_else(|| {
            (!source_id.is_empty()).then(|| {
                format!(
                    "emby-person-{}",
                    stable_identity(&format!("{source_server_id}:{source_id}"))
                )
            })
        })
        .ok_or_else(|| AppError::BadGateway("源 Emby 署名缺少可识别的 Id 或提供商编号".into()))
}

pub(super) fn provider_id<'a>(provider_ids: &'a Value, provider: &str) -> Option<&'a str> {
    provider_ids.as_object()?.iter().find_map(|(key, value)| {
        key.eq_ignore_ascii_case(provider)
            .then(|| value.as_str())
            .flatten()
            .map(str::trim)
            .filter(|value| !value.is_empty())
    })
}

pub(super) async fn save_person_image(
    state: &MigrationService,
    image: DownloadedImage,
) -> AppResult<(String, String)> {
    use crate::image_store::ImageStoreContext;
    let bytes = bytes::Bytes::from(image.bytes);
    state.images.validate_image(bytes.clone()).await?;
    let stored = emby_metadata::images::store_image_blob(
        &state.cache_dir,
        &bytes,
        image.content_type.as_deref(),
        None,
    )
    .await?;
    Ok((stored.path.to_string_lossy().into_owned(), stored.tag))
}
