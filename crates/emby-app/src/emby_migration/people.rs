use super::*;
use crate::image_store::remove_unreferenced_image_paths;
use emby_db::repo::people as people_repo;

const MAX_PORTRAIT_TRANSIENT_ATTEMPTS: u8 = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PortraitImportState {
    NotDeclared,
    Declared,
    Persisted,
    PermanentFailure,
    TransientFailure { attempts: u8 },
}

impl PortraitImportState {
    fn can_retry(self) -> bool {
        matches!(
            self,
            Self::TransientFailure { attempts } if attempts < MAX_PORTRAIT_TRANSIENT_ATTEMPTS
        )
    }

    fn failed(self, retryable: bool) -> Self {
        if !retryable {
            return Self::PermanentFailure;
        }
        let attempts = match self {
            Self::TransientFailure { attempts } => attempts.saturating_add(1),
            _ => 1,
        };
        Self::TransientFailure { attempts }
    }
}

#[derive(Clone)]
pub(super) struct CachedPerson {
    pub(super) identity: String,
    pub(super) id: Option<i64>,
    pub(super) tag: Option<String>,
    pub(super) profile_completed: bool,
    pub(super) portrait: PortraitImportState,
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
                && cache
                    .get(&id)
                    .is_none_or(|p| !p.profile_completed || p.portrait.can_retry())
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
    match probe_metadata(Path::new(path)).await {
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

async fn live_person(
    state: &MigrationService,
    id: i64,
    identity: &str,
) -> AppResult<people_repo::PersonRow> {
    people_repo::get_by_id(&state.db, id)
        .await?
        .filter(|row| row.identity_key == identity)
        .ok_or_else(|| AppError::Conflict("Person changed during import".into()))
}

fn portrait_declaration(detail: &Value, id: i64) -> PortraitImportState {
    let primary = detail.get("ImageTags").and_then(|tags| tags.get("Primary"));
    let tag = detail.get("PrimaryImageTag");
    if primary.is_none() && tag.is_none() {
        return PortraitImportState::NotDeclared;
    }
    if [primary, tag]
        .into_iter()
        .flatten()
        .any(|value| value.as_str().is_some_and(|tag| !tag.trim().is_empty()))
    {
        return PortraitImportState::Declared;
    }
    tracing::warn!(person = id, "Emby portrait has no valid image tag");
    PortraitImportState::PermanentFailure
}

fn portrait_retryable(error: &AppError) -> bool {
    error.is_retryable_db_error()
        || matches!(error, AppError::GatewayTimeout(_))
        || (matches!(error, AppError::IoError(_))
            && emby_core::outbound::transient_network_cause(error))
}

async fn download_portrait(
    state: &MigrationService,
    source: &SourceEmby,
    source_id: &str,
    cancel_rx: &mut ImportCancellation,
) -> Result<Option<(String, String)>, ImageFetchError> {
    let download = source.image_classified("Items", source_id, "Primary", 0);
    let Some(result) = until_cancelled(cancel_rx, download).await else {
        return Ok(None);
    };
    let image = result?.ok_or_else(|| AppError::NotFound("Missing person portrait".into()))?;
    save_person_image(state, image)
        .await
        .map(Some)
        .map_err(|error| ImageFetchError {
            retryable: portrait_retryable(&error),
            error,
        })
}

fn persisted_portrait(row: &people_repo::PersonRow) -> PortraitImportState {
    if row.image_path.is_some()
        && row
            .primary_image_tag
            .as_deref()
            .is_some_and(|s| !s.is_empty())
    {
        return PortraitImportState::Persisted;
    }
    tracing::warn!(
        person = row.id,
        "Person portrait changed or missing its tag"
    );
    PortraitImportState::PermanentFailure
}

async fn import_portrait(
    state: &MigrationService,
    source: &SourceEmby,
    source_id: &str,
    row: &mut people_repo::PersonRow,
    previous: PortraitImportState,
    cancel_rx: &mut ImportCancellation,
) -> AppResult<PortraitImportState> {
    if let Some(path) = row.image_path.as_deref() {
        let check = person_image_exists(&row.name, path);
        let Some(exists) = until_cancelled(cancel_rx, check).await else {
            return Ok(previous);
        };
        if exists? {
            return Ok(persisted_portrait(row));
        }
        let cleared = people_repo::clear_missing_import_image(&state.db, row, path).await?;
        *row = live_person(state, row.id, &row.identity_key).await?;
        if !cleared || row.image_path.is_some() {
            return Ok(persisted_portrait(row));
        }
    }
    if previous != PortraitImportState::Declared && !previous.can_retry() {
        return Ok(previous);
    }
    let (path, tag) = match download_portrait(state, source, source_id, cancel_rx).await {
        Ok(Some(saved)) => saved,
        Ok(None) => return Ok(previous),
        Err(failure) => {
            let outcome = previous.failed(failure.retryable);
            tracing::warn!(
                person = row.id, error = %failure.error, ?outcome, "Cannot import Emby portrait"
            );
            return Ok(outcome);
        }
    };
    // Complete the conditional publication even on cancellation. Only the
    // winning persisted snapshot can supply a tag for the credit.
    let result = people_repo::import_portrait(&state.db, row, &path, &tag).await;
    if !result
        .as_ref()
        .is_ok_and(|r| r.image_path.as_ref() == Some(&path))
    {
        remove_unreferenced_image_paths(&state.images, &[path]).await;
    }
    *row = result?;
    Ok(persisted_portrait(row))
}

async fn refresh_profile(
    state: &MigrationService,
    row: &people_repo::PersonRow,
    detail: &Value,
    stub: &PersonStub,
) -> AppResult<bool> {
    let overview = string_field(detail, "Overview").or_else(|| row.overview.clone());
    let external_urls = detail
        .get("ExternalUrls")
        .filter(|value| value.as_array().is_some_and(|items| !items.is_empty()))
        .unwrap_or(&row.external_urls);
    let premiere_date = date_field(detail, "PremiereDate").or(row.premiere_date);
    let production_locations = detail
        .get("ProductionLocations")
        .filter(|value| value.as_array().is_some_and(|items| !items.is_empty()))
        .unwrap_or(&row.production_locations);
    // Keep the refresh schedule intact unless an outstanding claim needs
    // superseding or the biography has changed.
    if row.metadata_refreshed_at.is_some()
        && row.metadata_refresh_attempted_at <= row.metadata_refreshed_at
        && row.name == stub.name.trim()
        && row.overview == overview
        && &row.external_urls == external_urls
        && row.premiere_date == premiere_date
        && &row.production_locations == production_locations
    {
        return Ok(false);
    }
    people_repo::import_profile(
        &state.db,
        row,
        people_repo::PersonMetadataRefresh {
            name: &stub.name,
            overview: overview.as_deref(),
            provider_ids: &stub.provider_ids,
            external_urls,
            premiere_date,
            production_locations,
            image_url: None,
            image_path: None,
            primary_image_tag: None,
        },
    )
    .await?;
    Ok(true)
}

struct PersonTask {
    source_id: String,
    person: CachedPerson,
    profile: Option<(PersonStub, Value, people_repo::PersonRow)>,
}

impl PersonTask {
    async fn run(
        &mut self,
        state: &MigrationService,
        source: &SourceEmby,
        mut cancel_rx: ImportCancellation,
    ) -> AppResult<()> {
        if is_cancelled(&cancel_rx) {
            return Ok(());
        }
        let mut row = match self.profile.take() {
            Some((stub, detail, row)) => {
                let refreshed = refresh_profile(state, &row, &detail, &stub).await?;
                self.person.profile_completed = true;
                self.person.portrait = portrait_declaration(&detail, row.id);
                if refreshed {
                    live_person(state, row.id, &row.identity_key).await?
                } else {
                    row
                }
            }
            None => {
                // Reload only the local publication snapshot. Never upsert
                // the stub or re-fetch a biography on a portrait retry.
                let id = self.person.id.ok_or(AppError::MissingObject)?;
                live_person(state, id, &self.person.identity).await?
            }
        };
        let result = import_portrait(
            state,
            source,
            &self.source_id,
            &mut row,
            self.person.portrait,
            &mut cancel_rx,
        )
        .await;
        self.person.tag = row.primary_image_tag.filter(|tag| !tag.is_empty());
        self.person.portrait = result?;
        Ok(())
    }
}

async fn run_person_tasks(
    state: &MigrationService,
    source: &SourceEmby,
    tasks: Vec<PersonTask>,
    cache: &mut PersonImportCache,
    cancel_rx: &ImportCancellation,
    first_error: &mut Option<AppError>,
) {
    let completed = futures_util::stream::iter(tasks.into_iter().map(|mut task| {
        let cancel_rx = cancel_rx.clone();
        async move {
            let result = task.run(state, source, cancel_rx).await;
            (task, result)
        }
    }))
    .buffer_unordered(IMPORT_IMAGE_CONCURRENCY)
    .collect::<Vec<_>>()
    .await;
    for (mut task, result) in completed {
        if let Err(error) = result {
            if task.person.profile_completed {
                let declared = task.person.portrait == PortraitImportState::Declared
                    || task.person.portrait.can_retry();
                task.person.portrait = task
                    .person
                    .portrait
                    .failed(declared && portrait_retryable(&error));
            }
            tracing::warn!(%error, "Emby import person sync failed");
            first_error.get_or_insert(error);
        }
        cache.insert(task.source_id, task.person);
    }
}

fn split_people<'a>(
    source_people: HashMap<String, &'a Value>,
    cache: &PersonImportCache,
) -> (Vec<(String, &'a Value)>, Vec<PersonTask>) {
    let mut profiles = Vec::new();
    let mut portraits = Vec::new();
    for (source_id, fallback) in source_people {
        let Some(person) = cache
            .get(&source_id)
            .filter(|person| person.profile_completed)
        else {
            profiles.push((source_id, fallback));
            continue;
        };
        if person.portrait.can_retry() {
            portraits.push(PersonTask {
                source_id,
                person: person.clone(),
                profile: None,
            });
        }
    }
    (profiles, portraits)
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
    let (missing, retries) = split_people(source_people, cache);
    run_person_tasks(state, source, retries, cache, cancel_rx, &mut first_error).await;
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
        let mut tasks = Vec::with_capacity(staged.len());
        for ((source_id, detail), stub) in staged.into_iter().zip(stubs) {
            let Some(row) = rows.get(&stub.identity_key) else {
                first_error.get_or_insert(AppError::MissingObject);
                continue;
            };
            tasks.push(PersonTask {
                source_id,
                person: CachedPerson {
                    identity: stub.identity_key.clone(),
                    id: Some(row.id),
                    tag: row.primary_image_tag.clone().filter(|tag| !tag.is_empty()),
                    profile_completed: false,
                    portrait: PortraitImportState::NotDeclared,
                },
                profile: Some((stub, detail, row.clone())),
            });
        }
        run_person_tasks(state, source, tasks, cache, cancel_rx, &mut first_error).await;
    }
    first_error.map_or(Ok(()), Err)
}

pub(super) fn import_credits(
    item: &Value,
    server: &str,
    cache: &PersonImportCache,
) -> AppResult<(Option<Value>, Vec<people_repo::ResolvedCredit>)> {
    let people = normalized_people(item, server, cache)?;
    let protected = source_lock(item)? == Some(true)
        || item["LockedFields"].as_array().is_some_and(|fields| {
            fields
                .iter()
                .filter_map(Value::as_str)
                .any(|name| emby_core::metadata_fields::field_locked(&[name.to_owned()], "Cast"))
        });
    if protected && people.is_none() {
        return Err(AppError::BadGateway(
            "Cannot lock missing or unresolved credits".into(),
        ));
    }
    // Only local cache entries supply IDs. Remote PublicId is never trusted.
    let resolved = item["People"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|credit| {
            let person = cache.get(&string_field(credit, "Id")?)?;
            Some(people_repo::ResolvedCredit {
                person_id: person.id?,
                identity_key: person.identity.clone(),
            })
        })
        .collect();
    Ok((people, resolved))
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
                if person.id.is_none() {
                    return Ok(None);
                }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn portrait_failures_only_schedule_remaining_portrait_work() {
        let item = json!({"People":[{"Id":"p","Name":"Person"}]});
        let declared = portrait_declaration(&json!({"ImageTags":{"Primary":"tag"}}), 7);
        let mut person = CachedPerson {
            identity: "identity".into(),
            id: Some(7),
            tag: None,
            profile_completed: true,
            portrait: declared,
        };
        for attempts in 1..=MAX_PORTRAIT_TRANSIENT_ATTEMPTS {
            person.portrait = person.portrait.failed(true);
            assert_eq!(
                person.portrait,
                PortraitImportState::TransientFailure { attempts }
            );
            let cache = HashMap::from([("p".into(), person.clone())]);
            let (profiles, retries) = split_people(uncached_people([&item], &cache), &cache);
            assert!(profiles.is_empty());
            assert_eq!(
                retries.len(),
                usize::from(attempts < MAX_PORTRAIT_TRANSIENT_ATTEMPTS)
            );
            assert!(retries.iter().all(|task| task.profile.is_none()));
        }
        for outcome in [
            PortraitImportState::Persisted,
            portrait_declaration(&json!({}), 7),
            portrait_declaration(&json!({"PrimaryImageTag":" "}), 7),
            declared.failed(false),
        ] {
            person.portrait = outcome;
            let cache = HashMap::from([("p".into(), person.clone())]);
            assert!(uncached_people([&item], &cache).is_empty());
        }
        assert_eq!(uncached_people([&item], &PersonImportCache::new()).len(), 1);
    }

    #[test]
    fn corrupt_portraits_and_permanent_io_failures_are_not_transient() {
        use std::io::ErrorKind;
        assert!(!portrait_retryable(&AppError::ValidationError(
            "corrupt".into()
        )));
        assert!(!portrait_retryable(&AppError::IoError(
            ErrorKind::PermissionDenied.into()
        )));
        assert!(portrait_retryable(&AppError::IoError(
            ErrorKind::TimedOut.into()
        )));
        assert!(portrait_retryable(&AppError::GatewayTimeout(
            "timeout".into()
        )));
    }
}
