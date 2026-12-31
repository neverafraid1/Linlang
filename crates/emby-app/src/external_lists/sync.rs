use super::*;
use emby_core::concurrency::lock_unpoisoned;
use emby_db::repo::external_lists::{PERMANENT_ERROR_PREFIX, SyncChange};
use sha2::{Digest, Sha256};
use std::sync::Mutex as StdMutex;

use emby_catalog::{charts::select_chart_window, virtual_libraries::physical_library_ids};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SyncFailureKind {
    Transient,
    Permanent,
}

#[derive(Debug)]
pub(super) struct SyncFailure {
    pub(super) kind: SyncFailureKind,
    pub(super) error: AppError,
}

impl SyncFailure {
    pub(super) fn transient(error: AppError) -> Self {
        Self {
            kind: SyncFailureKind::Transient,
            error,
        }
    }

    pub(super) fn permanent(error: AppError) -> Self {
        Self {
            kind: SyncFailureKind::Permanent,
            error,
        }
    }
}

#[derive(Debug)]
pub(super) enum SyncStepError {
    Cancelled,
    Failed(SyncFailure),
}

impl From<emby_db::DbError> for SyncStepError {
    fn from(error: emby_db::DbError) -> Self {
        let transient = error.is_retryable_db_error();
        let app_err: AppError = error.into();
        let failure = if transient {
            SyncFailure::transient(app_err)
        } else {
            SyncFailure::permanent(app_err)
        };
        Self::Failed(failure)
    }
}

type PermanentCredHashMap = HashMap<i64, (String, [u8; 32])>;

static PERMANENT_FAILURE_CRED_HASHES: OnceLock<StdMutex<PermanentCredHashMap>> = OnceLock::new();

fn permanent_cred_map() -> &'static StdMutex<PermanentCredHashMap> {
    PERMANENT_FAILURE_CRED_HASHES.get_or_init(|| StdMutex::new(HashMap::new()))
}

pub(super) fn clear_permanent_failure_record(list_id: i64) {
    lock_unpoisoned(permanent_cred_map()).remove(&list_id);
}

pub(crate) fn clear_permanent_failure_records_for_providers(providers: Option<&[&str]>) {
    let mut map = lock_unpoisoned(permanent_cred_map());
    match providers {
        None => map.clear(),
        Some(targets) => map.retain(|_, (provider, _)| !targets.contains(&provider.as_str())),
    }
}

const MAX_TRACKED_PERMANENT_FAILURE_LISTS: usize = 512;

fn record_permanent_failure_cred_hash(list_id: i64, provider: &str, hash: [u8; 32]) {
    let mut map = lock_unpoisoned(permanent_cred_map());
    if !map.contains_key(&list_id) && map.len() >= MAX_TRACKED_PERMANENT_FAILURE_LISTS {
        map.clear();
    }
    map.insert(list_id, (provider.to_owned(), hash));
}

fn hash_optional_field(hasher: &mut Sha256, label: &str, value: Option<&str>) {
    hasher.update(label.as_bytes());
    hasher.update([0]);
    if let Some(v) = value.map(str::trim).filter(|s| !s.is_empty()) {
        hasher.update([1]);
        hasher.update(v.as_bytes());
    } else {
        hasher.update([0]);
    }
    hasher.update([0xff]);
}

fn compute_provider_cred_hash(
    provider: &str,
    tmdb_api_key: Option<&str>,
    tmdb_api_base: Option<&str>,
    trakt_client_id: Option<&str>,
    trakt_api_base: Option<&str>,
    proxy_url: Option<&str>,
) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(provider.as_bytes());
    hasher.update([0]);
    hash_optional_field(&mut hasher, "proxy", proxy_url);
    match provider {
        "tmdb_list" => {
            hash_optional_field(&mut hasher, "tmdb_key", tmdb_api_key);
            hash_optional_field(&mut hasher, "tmdb_base", tmdb_api_base);
        }
        "trakt_list" => {
            hash_optional_field(&mut hasher, "trakt_client_id", trakt_client_id);
            hash_optional_field(&mut hasher, "trakt_api_base", trakt_api_base);
        }
        _ => {}
    }
    hasher.finalize().into()
}

async fn current_provider_cred_hash(state: &LibraryAdmin, provider: &str) -> [u8; 32] {
    let (tmdb_key, tmdb_base, proxy_url) = {
        let rt = state.runtime_config.read().await;
        (
            non_empty_config_value(rt.tmdb_api_key.clone()),
            non_empty_config_value(rt.tmdb_api_base_override.clone()),
            non_empty_config_value(rt.http_proxy.clone()),
        )
    };
    let (trakt_id, trakt_base) = if provider == "trakt_list" {
        match resolve_trakt_credentials(state).await {
            Ok(creds) => (Some(creds.client_id), Some(creds.api_base)),
            Err(_) => (None, None),
        }
    } else {
        (None, None)
    };
    compute_provider_cred_hash(
        provider,
        tmdb_key.as_deref(),
        tmdb_base.as_deref(),
        trakt_id.as_deref(),
        trakt_base.as_deref(),
        proxy_url.as_deref(),
    )
}

async fn permanent_failure_ids_with_changed_credentials(state: &LibraryAdmin) -> HashSet<i64> {
    let tracked: Vec<(i64, String, [u8; 32])> = lock_unpoisoned(permanent_cred_map())
        .iter()
        .map(|(&id, (provider, hash))| (id, provider.clone(), *hash))
        .collect();
    if tracked.is_empty() {
        return HashSet::new();
    }
    let mut current_by_provider: HashMap<String, [u8; 32]> = HashMap::new();
    let mut woken = HashSet::new();
    for (id, provider, recorded_hash) in tracked {
        let current = if let Some(&cached) = current_by_provider.get(&provider) {
            cached
        } else {
            let computed = current_provider_cred_hash(state, &provider).await;
            current_by_provider.insert(provider.clone(), computed);
            computed
        };
        if current != recorded_hash {
            woken.insert(id);
        }
    }
    woken
}

fn truncate_error_message(message: &str, max_chars: usize) -> String {
    let mut out: String = message.chars().take(max_chars).collect();
    if message.chars().count() > max_chars {
        out.push_str("...");
    }
    out
}

/// Sanitize and truncate an `AppError` while preserving its HTTP status code
/// variant, returning `(sanitized_app_error, persisted_last_error)`.
pub(super) fn sanitize_sync_error(
    error: AppError,
    secrets: &[&str],
    kind: SyncFailureKind,
) -> (AppError, String) {
    let clean = |raw: &str| {
        let redacted = redact_error_secrets(raw, secrets);
        truncate_error_message(&redacted, MAX_ERROR_MESSAGE_CHARS)
    };
    let sanitized_error = match error {
        AppError::ValidationError(msg) => AppError::ValidationError(clean(&msg)),
        AppError::BadGateway(msg) => AppError::BadGateway(clean(&msg)),
        AppError::GatewayTimeout(msg) => AppError::GatewayTimeout(clean(&msg)),
        AppError::ServiceUnavailable(msg) => AppError::ServiceUnavailable(clean(&msg)),
        AppError::Conflict(msg) => AppError::Conflict(clean(&msg)),
        AppError::NotFound(msg) => AppError::NotFound(clean(&msg)),
        AppError::Forbidden(msg) => AppError::Forbidden(clean(&msg)),
        AppError::Unauthorized(msg) => AppError::Unauthorized(clean(&msg)),
        AppError::InternalError(msg) => AppError::InternalError(clean(&msg)),
        other => AppError::InternalError(clean(&other.to_string())),
    };
    let display = clean(&sanitized_error.to_string());
    let persisted = match kind {
        SyncFailureKind::Permanent if !display.starts_with(PERMANENT_ERROR_PREFIX) => {
            truncate_error_message(
                &format!("{PERMANENT_ERROR_PREFIX}{display}"),
                MAX_ERROR_MESSAGE_CHARS,
            )
        }
        _ => display,
    };
    (sanitized_error, persisted)
}

pub(super) fn ordered_collection_version_ids(
    list: &ExternalListRow,
    pins: &[external_lists::PinnedMatchTarget],
    entries: &[impl external_lists::MatchEntry],
    matches: &HashMap<i64, external_lists::LocalMatchTarget>,
) -> Vec<i64> {
    let pinned = pins.iter().map(|pin| (pin.content_id, pin.version_id));
    let ranked = entries.iter().filter_map(|entry| {
        let target = matches.get(&entry.match_key().0)?;
        Some((target.content_id, target.version_id))
    });
    let mut seen = HashSet::new();
    pinned
        .chain(ranked)
        .filter_map(|(content, version)| seen.insert(content).then_some(version))
        .take(resolve_max_items(list.max_items))
        .collect()
}

async fn finish_match_window(
    pool: &emby_db::PgPool,
    list: &ExternalListRow,
    libraries: &[i64],
    entries: &[impl external_lists::MatchEntry + Sync],
    matches: HashMap<i64, external_lists::LocalMatchTarget>,
) -> emby_db::DbResult<external_lists::LocalMatches> {
    let policy = VisibilityPolicy::default();
    let versions = if list.output_mode == "collection" && list.target_collection_id.is_some() {
        let pins = external_lists::filter_visible_pinned_targets(
            pool,
            &list.pinned_item_ids,
            libraries,
            &list.collection_type,
            policy,
        )
        .await?;
        Some(ordered_collection_version_ids(
            list, &pins, entries, &matches,
        ))
    } else {
        None
    };
    Ok(external_lists::LocalMatches {
        total: i32::try_from(entries.len()).unwrap_or(i32::MAX),
        matched: i32::try_from(matches.len()).unwrap_or(i32::MAX),
        versions,
    })
}

/// Both an upstream sync and an edit of an existing list apply the same
/// source, item-type and rank limits as browsing the chart.
async fn match_window(
    pool: &emby_db::PgPool,
    list: &ExternalListRow,
    libraries: &[i64],
    entries: &[impl external_lists::MatchEntry + Sync],
) -> emby_db::DbResult<external_lists::LocalMatches> {
    let matches = external_lists::match_items_to_local_targets(
        pool,
        entries,
        libraries,
        VisibilityPolicy::default(),
    )
    .await?;
    finish_match_window(pool, list, libraries, entries, matches).await
}

struct RuntimeSyncSnapshot {
    tmdb_api_key: Option<String>,
    tmdb_api_base_override: Option<String>,
    trakt_client_id: Option<String>,
    trakt_api_base: Option<String>,
    preferred_language: String,
    http: Option<HttpClientSnapshot>,
    fallback_proxy_for_redaction: Option<String>,
}

impl RuntimeSyncSnapshot {
    fn proxy_url(&self) -> Option<&str> {
        self.http
            .as_ref()
            .and_then(|snap| snap.proxy_url.as_deref())
            .or(self.fallback_proxy_for_redaction.as_deref())
    }

    fn collect_secrets(&self, source_url: &str) -> Vec<String> {
        let mut out = Vec::new();
        if let Some(key) = self.tmdb_api_key.as_deref() {
            out.push(key.to_owned());
        }
        if let Some(trakt_key) = self.trakt_client_id.as_deref() {
            out.push(trakt_key.to_owned());
        }
        if let Some(proxy) = self.proxy_url() {
            out.push(proxy.to_owned());
            push_url_secrets(proxy, &mut out);
        }
        push_url_secrets(source_url, &mut out);
        out
    }

    fn provider_cred_hash(&self, provider: &str) -> [u8; 32] {
        compute_provider_cred_hash(
            provider,
            self.tmdb_api_key.as_deref(),
            self.tmdb_api_base_override.as_deref(),
            self.trakt_client_id.as_deref(),
            self.trakt_api_base.as_deref(),
            self.proxy_url(),
        )
    }
}

async fn load_runtime_sync_snapshot(state: &LibraryAdmin) -> RuntimeSyncSnapshot {
    let (tmdb_api_key, tmdb_api_base_override, preferred_language) = {
        let rt = state.runtime_config.read().await;
        (
            non_empty_config_value(rt.tmdb_api_key.clone()),
            non_empty_config_value(rt.tmdb_api_base_override.clone()),
            non_empty_config_value(rt.preferred_metadata_language.clone())
                .unwrap_or_else(|| "zh-CN".to_owned()),
        )
    };
    RuntimeSyncSnapshot {
        tmdb_api_key,
        tmdb_api_base_override,
        trakt_client_id: None,
        trakt_api_base: None,
        preferred_language,
        http: None,
        fallback_proxy_for_redaction: None,
    }
}

struct PreparedSync {
    entries: Vec<UpsertExternalListItem>,
    matches: external_lists::LocalMatches,
}

async fn prepare_external_list_sync(
    state: &LibraryAdmin,
    list: &ExternalListRow,
    snap: &mut RuntimeSyncSnapshot,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> Result<PreparedSync, SyncStepError> {
    let pool = &state.db;
    if is_cancelled(cancel_rx) {
        return Err(SyncStepError::Cancelled);
    }
    let http = match http_client_snapshot(state).await {
        Ok(snapshot) => snapshot,
        Err(err) => {
            snap.fallback_proxy_for_redaction =
                non_empty_config_value(state.runtime_config.read().await.http_proxy.clone());
            return Err(SyncStepError::Failed(SyncFailure::permanent(err)));
        }
    };
    snap.http = Some(http.clone());

    let fetched = match list.provider.as_str() {
        "mdblist" => {
            let secret_strings = snap.collect_secrets(&list.source_url);
            let secrets: Vec<&str> = secret_strings.iter().map(String::as_str).collect();
            fetch_mdblist_items(&http, list, &secrets, cancel_rx).await
        }
        "tmdb_list" => {
            let secret_strings = snap.collect_secrets(&list.source_url);
            let secrets: Vec<&str> = secret_strings.iter().map(String::as_str).collect();
            fetch_tmdb_list_items(
                state,
                &http,
                list,
                snap.tmdb_api_key.as_deref(),
                snap.tmdb_api_base_override.as_deref(),
                &snap.preferred_language,
                &secrets,
                cancel_rx,
            )
            .await
        }
        "trakt_list" => {
            let creds = resolve_trakt_credentials(state)
                .await
                .map_err(|err| SyncStepError::Failed(SyncFailure::permanent(err)))?;
            snap.trakt_client_id = Some(creds.client_id.clone());
            snap.trakt_api_base = Some(creds.api_base.clone());
            let secret_strings = snap.collect_secrets(&list.source_url);
            let secrets: Vec<&str> = secret_strings.iter().map(String::as_str).collect();
            fetch_trakt_list_items(&creds, &http, list, &secrets, cancel_rx).await
        }
        other => {
            return Err(SyncStepError::Failed(SyncFailure::permanent(
                AppError::ValidationError(format!("不支持的外部榜单来源: {other}")),
            )));
        }
    };

    // A stop while the upstream request was in flight discards its response,
    // including a transport/parse error. No database operation is abandoned.
    if is_cancelled(cancel_rx) {
        return Err(SyncStepError::Cancelled);
    }
    let mut fetched_items = fetched?;
    fetched_items.sort_by_key(|item| item.position);
    let mut entries = select_chart_window(list, fetched_items);

    let effective_library_ids =
        physical_library_ids(pool, list.source_library_ids.as_deref(), None, None).await?;
    let initial_matches = external_lists::match_items_to_local_targets(
        pool,
        &entries,
        &effective_library_ids,
        VisibilityPolicy::default(),
    )
    .await?;

    let mut did_enrichment_io = false;
    if matches!(list.provider.as_str(), "mdblist" | "trakt_list") {
        let existing_items = external_lists::list_items(pool, list.id).await?;
        merge_existing_enriched_metadata(&mut entries, &existing_items, &snap.preferred_language);

        if list.show_missing_items
            && let Some(api_key) = snap.tmdb_api_key.as_deref()
        {
            let secret_strings = snap.collect_secrets(&list.source_url);
            let secrets: Vec<&str> = secret_strings.iter().map(String::as_str).collect();
            did_enrichment_io = enrich_missing_mdblist_items(
                state,
                &http,
                list.id,
                &initial_matches,
                api_key,
                snap.tmdb_api_base_override.as_deref(),
                &snap.preferred_language,
                &secrets,
                &mut entries,
                cancel_rx,
            )
            .await?;
        }
    }

    if is_cancelled(cancel_rx) {
        return Err(SyncStepError::Cancelled);
    }

    // Reuse the initial provider match table when zero slow enrichment HTTP
    // calls ran; otherwise re-match authoritatively right before publication.
    let matches = if did_enrichment_io {
        match_window(pool, list, &effective_library_ids, &entries).await?
    } else {
        finish_match_window(
            pool,
            list,
            &effective_library_ids,
            &entries,
            initial_matches,
        )
        .await?
    };
    if is_cancelled(cancel_rx) {
        return Err(SyncStepError::Cancelled);
    }

    Ok(PreparedSync { entries, matches })
}

/// Compute membership before the edit transaction. Publication checks that
/// the list we matched against is still current, including upstream identity.
pub(super) async fn local_matches(
    state: &LibraryAdmin,
    list: &ExternalListRow,
) -> AppResult<external_lists::LocalMatches> {
    let pool = &state.db;
    let effective_library_ids =
        physical_library_ids(pool, list.source_library_ids.as_deref(), None, None).await?;
    let entries = select_chart_window(list, external_lists::list_item_stubs(pool, list.id).await?);
    Ok(match_window(pool, list, &effective_library_ids, &entries).await?)
}

async fn publish_fetched_owned(
    state: &LibraryAdmin,
    guard: OwnedMutexGuard<()>,
    list: &ExternalListRow,
    prepared: PreparedSync,
) -> AppResult<ListOutcome> {
    let owner = state.clone();
    let expected = list.clone();
    let list_id = list.id;
    let outcome = state
        .jobs
        .run_owned(async move {
            let _guard = guard;
            let published = external_lists::publish_sync(
                &owner.db,
                &expected,
                SyncChange::Fetched {
                    items: &prepared.entries,
                    matched: prepared.matches.matched,
                    versions: prepared.matches.versions.as_deref(),
                    at: Utc::now(),
                },
            )
            .await;
            // Invalidate only at the publication boundary, including a lost
            // commit acknowledgement. Fetch failures cannot have changed the
            // media snapshot.
            owner.media_cache.invalidate_media_read_cache().await;
            let (list, synced_collection_items) = published?;
            clear_permanent_failure_record(list_id);
            Ok::<_, AppError>(ListOutcome {
                list,
                total_entries: prepared.entries.len(),
                matched_entries: prepared.matches.matched as usize,
                synced_collection_items,
            })
        })
        .await?;
    Ok(outcome)
}

async fn publish_failed_owned(
    state: &LibraryAdmin,
    guard: OwnedMutexGuard<()>,
    list: &ExternalListRow,
    err_msg: String,
    permanent_cred_hash: Option<(String, [u8; 32])>,
) {
    let owner = state.clone();
    let expected = list.clone();
    let list_id = list.id;
    let res = state
        .jobs
        .run_owned(async move {
            let _guard = guard;
            external_lists::publish_sync(&owner.db, &expected, SyncChange::Failed(&err_msg))
                .await
                .map_err(AppError::from)?;
            match permanent_cred_hash {
                Some((provider, hash)) => {
                    record_permanent_failure_cred_hash(list_id, &provider, hash);
                }
                None => clear_permanent_failure_record(list_id),
            }
            Ok::<_, AppError>(())
        })
        .await;
    if let Err(status_err) = res {
        warn!(
            list_id,
            %status_err,
            "Failed to record external list sync error status"
        );
    }
}

pub(super) async fn run_locked(
    state: &LibraryAdmin,
    guard: OwnedMutexGuard<()>,
    list: &ExternalListRow,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> AppResult<Option<ListOutcome>> {
    let mut snap = load_runtime_sync_snapshot(state).await;

    match prepare_external_list_sync(state, list, &mut snap, cancel_rx).await {
        Ok(prepared) => publish_fetched_owned(state, guard, list, prepared)
            .await
            .map(Some),
        Err(SyncStepError::Cancelled) => Ok(None),
        Err(SyncStepError::Failed(failure)) => {
            let secret_strings = snap.collect_secrets(&list.source_url);
            let secrets: Vec<&str> = secret_strings.iter().map(String::as_str).collect();
            let (sanitized_err, persisted_msg) =
                sanitize_sync_error(failure.error, &secrets, failure.kind);
            let permanent_cred_hash = (failure.kind == SyncFailureKind::Permanent).then(|| {
                (
                    list.provider.clone(),
                    snap.provider_cred_hash(&list.provider),
                )
            });
            publish_failed_owned(state, guard, list, persisted_msg, permanent_cred_hash).await;
            Err(sanitized_err)
        }
    }
}

pub async fn sync_due_external_lists_cancelable(
    state: &LibraryAdmin,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> AppResult<(usize, usize)> {
    let at = Utc::now();
    let mut due_ids = external_lists::due_ids(&state.db, at).await?;
    let cred_changed_ids = permanent_failure_ids_with_changed_credentials(state).await;
    if !cred_changed_ids.is_empty() {
        let existing: HashSet<i64> = due_ids.iter().copied().collect();
        let mut extra: Vec<i64> = cred_changed_ids
            .iter()
            .copied()
            .filter(|id| !existing.contains(id))
            .collect();
        extra.sort_unstable();
        due_ids.extend(extra);
    }
    let mut succeeded = 0usize;
    let mut failed = 0usize;

    for id in due_ids {
        if is_cancelled(cancel_rx) {
            info!(
                succeeded,
                failed, "Cancelled scheduled external list sync between lists"
            );
            break;
        }
        let result = if cred_changed_ids.contains(&id) {
            service::execute_sync_due_including_permanent(state, id, at, cancel_rx).await
        } else {
            execute(
                state,
                ListAction::SyncDue {
                    id,
                    at,
                    cancel: cancel_rx,
                },
            )
            .await
        };
        match result {
            Ok(Some(outcome)) => {
                succeeded += 1;
                info!(
                    list_id = id,
                    name = %outcome.list.name,
                    total = outcome.total_entries,
                    matched = outcome.matched_entries,
                    "Synced due external list"
                );
            }
            Ok(None) if is_cancelled(cancel_rx) => {
                info!(list_id = id, "Cancelled scheduled external list sync");
                break;
            }
            Ok(None) => continue,
            Err(error) => {
                failed += 1;
                warn!(
                    list_id = id,
                    %error,
                    "Failed to sync due external list"
                );
            }
        }
    }

    Ok((succeeded, failed))
}
