use super::*;
use emby_db::repo::external_lists::recovery;
use emby_db::repo::external_lists::{PERMANENT_ERROR_PREFIX, SyncChange};
use sha2::{Digest, Sha256};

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

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum SyncTrigger {
    Automatic,
    Manual,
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

async fn current_provider_cred_hash(state: &LibraryAdmin, provider: &str) -> AppResult<[u8; 32]> {
    Ok(load_runtime_sync_snapshot(state, provider)
        .await?
        .provider_cred_hash(provider))
}

async fn permanent_failure_ids_with_changed_credentials(
    state: &LibraryAdmin,
) -> AppResult<(HashSet<i64>, usize)> {
    let tracked = recovery::load_failed_credentials_isolated(&state.db).await?;
    for (id, error) in &tracked.corrupt {
        warn!(list_id = *id,%error,"Corrupt external list failure setting");
    }
    let mut current_by_provider: HashMap<String, [u8; 32]> = HashMap::new();
    let mut woken = HashSet::new();
    for (id, provider, recorded_hash) in tracked.valid {
        let current = if let Some(&cached) = current_by_provider.get(&provider) {
            cached
        } else {
            let computed = current_provider_cred_hash(state, &provider).await?;
            current_by_provider.insert(provider.clone(), computed);
            computed
        };
        if current != recorded_hash {
            woken.insert(id);
        }
    }
    Ok((woken, tracked.corrupt.len()))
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
) -> emby_db::DbResult<Vec<i64>> {
    let pinned = pins.iter().map(|pin| (pin.content_id, pin.version_id));
    let ranked = entries.iter().filter_map(|entry| {
        let target = matches.get(&entry.match_key().0)?;
        Some((target.content_id, target.version_id))
    });
    let mut seen = HashSet::new();
    Ok(pinned
        .chain(ranked)
        .filter_map(|(content, version)| seen.insert(content).then_some(version))
        .take(external_lists::fetch_cap(list.max_items)?)
        .collect())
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
        )?)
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
    trakt: Option<TraktRuntimeCredentials>,
    preferred_language: String,
    http: Option<HttpClientSnapshot>,
    fallback_proxy_for_redaction: Option<String>,
}

impl RuntimeSyncSnapshot {
    fn proxy_url(&self) -> Option<&str> {
        self.http
            .as_ref()
            .map_or(self.fallback_proxy_for_redaction.as_deref(), |snap| {
                snap.proxy_url.as_deref()
            })
    }

    fn collect_secrets(&self, source_url: &str) -> Vec<String> {
        let mut out = Vec::new();
        if let Some(key) = self.tmdb_api_key.as_deref() {
            out.push(key.to_owned());
        }
        if let Some(trakt) = &self.trakt {
            out.push(trakt.client_id.clone());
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
            self.trakt.as_ref().map(|creds| creds.client_id.as_str()),
            self.trakt.as_ref().map(|creds| creds.api_base.as_str()),
            self.proxy_url(),
        )
    }
}

async fn load_runtime_sync_snapshot(
    state: &LibraryAdmin,
    provider: &str,
) -> emby_db::DbResult<RuntimeSyncSnapshot> {
    let trakt = if provider == "trakt_list" {
        resolve_trakt_credentials(state).await?
    } else {
        None
    };
    let (tmdb_api_key, tmdb_api_base_override, preferred_language, proxy) = {
        let rt = state.runtime_config.read().await;
        (
            non_empty_config_value(rt.tmdb_api_key.clone()),
            non_empty_config_value(rt.tmdb_api_base_override.clone()),
            non_empty_config_value(rt.preferred_metadata_language.clone())
                .unwrap_or_else(|| "zh-CN".to_owned()),
            non_empty_config_value(rt.http_proxy.clone()),
        )
    };
    Ok(RuntimeSyncSnapshot {
        tmdb_api_key,
        tmdb_api_base_override,
        trakt,
        preferred_language,
        http: None,
        fallback_proxy_for_redaction: proxy,
    })
}

struct PreparedSync {
    entries: Vec<UpsertExternalListItem>,
    matches: external_lists::LocalMatches,
    misses: Vec<[u8; 32]>,
}

fn enrichment_fingerprint(
    key: Option<&str>,
    tmdb_api_base: Option<&str>,
    proxy: Option<&str>,
) -> [u8; 32] {
    compute_provider_cred_hash("tmdb_list", key, tmdb_api_base, None, None, proxy)
}

fn skip_enrichment(trigger: SyncTrigger, stored: Option<[u8; 32]>, current: [u8; 32]) -> bool {
    trigger == SyncTrigger::Automatic && stored == Some(current)
}

async fn enrich_window(
    state: &LibraryAdmin,
    list: &ExternalListRow,
    snap: &RuntimeSyncSnapshot,
    entries: &mut [UpsertExternalListItem],
    matches: &HashMap<i64, external_lists::LocalMatchTarget>,
    trigger: SyncTrigger,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> Result<(bool, Vec<[u8; 32]>), SyncStepError> {
    if !matches!(list.provider.as_str(), "mdblist" | "trakt_list") {
        return Ok((false, Vec::new()));
    }
    let existing_items = external_lists::list_items(&state.db, list.id).await?;
    merge_existing_enriched_metadata(entries, &existing_items, &snap.preferred_language);
    let fingerprint = enrichment_fingerprint(
        snap.tmdb_api_key.as_deref(),
        snap.tmdb_api_base_override.as_deref(),
        snap.proxy_url(),
    );
    let previous = recovery::enrichment_misses(&state.db, list.id).await?;
    let mut progress =
        EnrichmentProgress::new(entries, fingerprint, &snap.preferred_language, &previous);
    let stored = recovery::tmdb_suppression(&state.db).await?;
    let mut ran = false;
    if list.show_missing_items
        && !skip_enrichment(trigger, stored, fingerprint)
        && let Some(api_key) = snap.tmdb_api_key.as_deref()
        && let Some(http) = snap.http.as_ref()
    {
        let secret_strings = snap.collect_secrets(&list.source_url);
        let secrets: Vec<&str> = secret_strings.iter().map(String::as_str).collect();
        let request = EnrichmentRequest {
            list_id: list.id,
            tmdb_api_key: api_key,
            tmdb_api_base_override: snap.tmdb_api_base_override.as_deref(),
            language: &snap.preferred_language,
            secrets: &secrets,
        };
        ran = enrich_missing_mdblist_items(
            state,
            http,
            request,
            matches,
            entries,
            &mut progress,
            cancel_rx,
        )
        .await?;
    }
    if progress.permanent {
        recovery::suppress_tmdb(&state.db, stored, fingerprint).await?;
    } else if trigger == SyncTrigger::Manual && stored == Some(fingerprint) {
        // Explicit sync releases the suppression even when every candidate
        // was already localized or an item-level miss.
        recovery::clear_tmdb_suppression(&state.db, fingerprint).await?;
    }
    Ok((ran, progress.misses.into_iter().collect()))
}

async fn prepare_external_list_sync(
    state: &LibraryAdmin,
    list: &ExternalListRow,
    snap: &mut RuntimeSyncSnapshot,
    trigger: SyncTrigger,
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
                EnrichmentRequest {
                    list_id: list.id,
                    tmdb_api_key: snap.tmdb_api_key.as_deref().ok_or_else(|| {
                        SyncStepError::Failed(SyncFailure::permanent(AppError::ValidationError(
                            "同步 TMDB 榜单需要先在系统设置中配置 TMDB API Key".into(),
                        )))
                    })?,
                    tmdb_api_base_override: snap.tmdb_api_base_override.as_deref(),
                    language: &snap.preferred_language,
                    secrets: &secrets,
                },
                cancel_rx,
            )
            .await
        }
        "trakt_list" => {
            let creds = snap.trakt.as_ref().ok_or_else(|| {
                SyncStepError::Failed(SyncFailure::permanent(AppError::ValidationError(
                    MISSING_TRAKT_CLIENT_ID_ERROR.into(),
                )))
            })?;
            let secret_strings = snap.collect_secrets(&list.source_url);
            let secrets: Vec<&str> = secret_strings.iter().map(String::as_str).collect();
            fetch_trakt_list_items(creds, &http, list, &secrets, cancel_rx).await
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
    let mut entries = select_chart_window(list, fetched_items)?;

    let effective_library_ids =
        physical_library_ids(pool, list.source_library_ids.as_deref(), None, None).await?;
    let initial_matches = external_lists::match_items_to_local_targets(
        pool,
        &entries,
        &effective_library_ids,
        VisibilityPolicy::default(),
    )
    .await?;

    let (did_enrichment_io, misses) = enrich_window(
        state,
        list,
        snap,
        &mut entries,
        &initial_matches,
        trigger,
        cancel_rx,
    )
    .await?;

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

    Ok(PreparedSync {
        entries,
        matches,
        misses,
    })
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
    let entries = select_chart_window(list, external_lists::list_item_stubs(pool, list.id).await?)?;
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
    let outcome = state
        .jobs
        .run_owned(async move {
            let _guard = guard;
            let published = external_lists::publish_sync(
                &owner.db,
                &expected,
                SyncChange::Fetched {
                    items: &prepared.entries,
                    misses: &prepared.misses,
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
    permanent_cred_hash: Option<[u8; 32]>,
) -> AppResult<()> {
    let owner = state.clone();
    let expected = list.clone();
    state
        .jobs
        .run_owned(async move {
            let _guard = guard;
            external_lists::publish_sync(
                &owner.db,
                &expected,
                SyncChange::Failed(&err_msg, permanent_cred_hash),
            )
            .await?;
            Ok::<_, AppError>(())
        })
        .await
}

pub(super) async fn run_locked(
    state: &LibraryAdmin,
    guard: OwnedMutexGuard<()>,
    list: &ExternalListRow,
    trigger: SyncTrigger,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> AppResult<Option<ListOutcome>> {
    let mut snap = load_runtime_sync_snapshot(state, &list.provider).await?;
    // Recheck the exact credentials used for the request after acquiring the
    // list guard. A second credentials lookup could race another correction.
    if trigger == SyncTrigger::Automatic && external_lists::is_permanent_sync_error(list) {
        let previous = recovery::failed_credential(&state.db, list.id).await?;
        if previous.is_none_or(|hash| hash == snap.provider_cred_hash(&list.provider)) {
            return Ok(None);
        }
    }

    match prepare_external_list_sync(state, list, &mut snap, trigger, cancel_rx).await {
        Ok(prepared) => publish_fetched_owned(state, guard, list, prepared)
            .await
            .map(Some),
        Err(SyncStepError::Cancelled) => Ok(None),
        Err(SyncStepError::Failed(failure)) => {
            let secret_strings = snap.collect_secrets(&list.source_url);
            let secrets: Vec<&str> = secret_strings.iter().map(String::as_str).collect();
            let (sanitized_err, persisted_msg) =
                sanitize_sync_error(failure.error, &secrets, failure.kind);
            let permanent_cred_hash = (failure.kind == SyncFailureKind::Permanent)
                .then(|| snap.provider_cred_hash(&list.provider));
            publish_failed_owned(state, guard, list, persisted_msg, permanent_cred_hash).await?;
            Err(sanitized_err)
        }
    }
}

async fn scheduled_sync_ids(
    state: &LibraryAdmin,
    at: chrono::DateTime<Utc>,
) -> AppResult<(Vec<i64>, HashSet<i64>, usize)> {
    let mut due_ids = external_lists::due_ids(&state.db, at).await?;
    let (cred_changed_ids, failed) = permanent_failure_ids_with_changed_credentials(state).await?;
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
    Ok((due_ids, cred_changed_ids, failed))
}

struct SyncTotals {
    succeeded: usize,
    failed: usize,
}

impl SyncTotals {
    fn record(&mut self, id: i64, result: AppResult<Option<ListOutcome>>) {
        match result {
            Ok(Some(outcome)) => {
                self.succeeded += 1;
                info!(
                    list_id = id,
                    name = %outcome.list.name,
                    total = outcome.total_entries,
                    matched = outcome.matched_entries,
                    "Synced due external list"
                );
            }
            Ok(None) => {}
            Err(error) => {
                self.failed += 1;
                warn!(list_id = id, %error, "Failed to sync due external list");
            }
        }
    }
}

pub async fn sync_due_external_lists_cancelable(
    state: &LibraryAdmin,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> AppResult<(usize, usize)> {
    let at = Utc::now();
    let (due_ids, cred_changed_ids, failed) = scheduled_sync_ids(state, at).await?;
    let mut totals = SyncTotals {
        succeeded: 0,
        failed,
    };

    for id in due_ids {
        if is_cancelled(cancel_rx) {
            info!(
                succeeded = totals.succeeded,
                failed = totals.failed,
                "Cancelled scheduled external list sync between lists"
            );
            break;
        }
        let result = if cred_changed_ids.contains(&id) {
            service::execute_sync_due_including_permanent(state, id, cancel_rx).await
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
        if matches!(result, Ok(None)) && is_cancelled(cancel_rx) {
            info!(list_id = id, "Cancelled scheduled external list sync");
            break;
        }
        totals.record(id, result);
    }

    Ok((totals.succeeded, totals.failed))
}

#[cfg(test)]
mod recovery_tests {
    use super::*;

    #[test]
    fn restart_recovers_only_after_normalized_credentials_change() {
        let fingerprint = |id: &str, proxy: &str| {
            let creds = trakt_credentials_from_sources(HashMap::new(), |name| {
                (name == "TRAKT_CLIENT_ID").then(|| id.to_owned())
            })
            .unwrap();
            compute_provider_cred_hash(
                "trakt_list",
                None,
                None,
                Some(&creds.client_id),
                Some(&creds.api_base),
                Some(proxy),
            )
        };
        let stored = fingerprint("old", "proxy");
        assert_eq!(stored, fingerprint(" old ", "proxy "));
        assert_ne!(stored, fingerprint("new", "proxy"));
        assert_ne!(stored, fingerprint("old", "new proxy"));
    }

    #[test]
    fn only_matching_automatic_enrichment_is_suppressed() {
        let current = enrichment_fingerprint(Some("key"), None, None);
        assert_eq!(
            current,
            enrichment_fingerprint(Some(" key "), Some(" "), Some(" "))
        );
        assert_ne!(current, enrichment_fingerprint(Some("other"), None, None));
        assert_ne!(
            current,
            enrichment_fingerprint(Some("key"), None, Some("proxy"))
        );

        let with_base_a = enrichment_fingerprint(Some("key"), Some("https://tmdb-a.example"), None);
        assert_eq!(
            with_base_a,
            enrichment_fingerprint(Some("key"), Some(" https://tmdb-a.example "), None)
        );
        let with_base_b = enrichment_fingerprint(Some("key"), Some("https://tmdb-b.example"), None);
        assert_ne!(current, with_base_a);
        assert_ne!(with_base_a, with_base_b);

        let snap = RuntimeSyncSnapshot {
            tmdb_api_key: Some("key".into()),
            tmdb_api_base_override: Some("https://tmdb-a.example".into()),
            trakt: None,
            preferred_language: "zh-CN".into(),
            http: None,
            fallback_proxy_for_redaction: None,
        };
        assert_eq!(with_base_a, snap.provider_cred_hash("tmdb_list"));

        assert!(skip_enrichment(
            SyncTrigger::Automatic,
            Some(current),
            current
        ));
        assert!(!skip_enrichment(
            SyncTrigger::Manual,
            Some(current),
            current
        ));
        // Updating tmdb_api_base_override changes the fingerprint and releases old suppression.
        assert!(!skip_enrichment(
            SyncTrigger::Automatic,
            Some(current),
            with_base_a
        ));
        assert!(!skip_enrichment(
            SyncTrigger::Automatic,
            Some(with_base_a),
            with_base_b
        ));
        assert!(!skip_enrichment(
            SyncTrigger::Automatic,
            Some([8; 32]),
            current
        ));
        assert!(!skip_enrichment(SyncTrigger::Automatic, None, current));
    }
}
