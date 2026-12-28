use super::*;
use emby_db::repo::external_lists::SyncChange;

use emby_catalog::virtual_libraries::physical_library_ids;

fn truncate_error_message(message: &str, max_chars: usize) -> String {
    let mut out: String = message.chars().take(max_chars).collect();
    if message.chars().count() > max_chars {
        out.push_str("...");
    }
    out
}

pub(super) enum SyncStepError {
    Cancelled,
    Failed(AppError),
}

impl From<emby_db::DbError> for SyncStepError {
    fn from(error: emby_db::DbError) -> Self {
        Self::Failed(error.into())
    }
}

pub(super) fn ordered_collection_version_ids(
    list: &ExternalListRow,
    entries: &[impl external_lists::MatchEntry],
    matched_map: &HashMap<i64, i64>,
) -> Vec<i64> {
    let cap = resolve_max_items(list.max_items);
    let mut ordered_ids = Vec::with_capacity(list.pinned_item_ids.len() + matched_map.len());
    let mut seen = HashSet::with_capacity(list.pinned_item_ids.len() + matched_map.len());
    for &pinned_id in &list.pinned_item_ids {
        if ordered_ids.len() >= cap {
            break;
        }
        if pinned_id > 0 && seen.insert(pinned_id) {
            ordered_ids.push(pinned_id);
        }
    }
    for item in entries {
        if ordered_ids.len() >= cap {
            break;
        }
        let (id, media_type, _, _) = item.match_key();
        if !matches_collection_type(media_type, &list.collection_type) {
            continue;
        }
        if let Some(&version_id) = matched_map.get(&id)
            && seen.insert(version_id)
        {
            ordered_ids.push(version_id);
        }
    }
    ordered_ids
}

fn planned_collection_replacement(
    list: &ExternalListRow,
    entries: &[impl external_lists::MatchEntry],
    matched_map: &HashMap<i64, i64>,
) -> Option<Vec<i64>> {
    if list.output_mode != "collection" {
        return None;
    }
    list.target_collection_id?;
    Some(ordered_collection_version_ids(list, entries, matched_map))
}

struct RuntimeSyncSnapshot {
    tmdb_api_key: Option<String>,
    tmdb_api_base_override: Option<String>,
    trakt_client_id: Option<String>,
    preferred_language: String,
    has_proxy: bool,
    http_proxy: Option<String>,
}

async fn load_runtime_sync_snapshot(state: &LibraryAdmin) -> RuntimeSyncSnapshot {
    let (tmdb_api_key, tmdb_api_base_override, preferred_language, http_proxy) = {
        let rt = state.runtime_config.read().await;
        (
            non_empty_config_value(rt.tmdb_api_key.clone()),
            non_empty_config_value(rt.tmdb_api_base_override.clone()),
            non_empty_config_value(rt.preferred_metadata_language.clone())
                .unwrap_or_else(|| "zh-CN".to_owned()),
            non_empty_config_value(rt.http_proxy.clone()),
        )
    };
    RuntimeSyncSnapshot {
        tmdb_api_key,
        tmdb_api_base_override,
        trakt_client_id: None,
        preferred_language,
        has_proxy: http_proxy.is_some(),
        http_proxy,
    }
}

async fn sync_external_list_inner(
    state: &LibraryAdmin,
    list: &ExternalListRow,
    snap: &mut RuntimeSyncSnapshot,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> Result<ListOutcome, SyncStepError> {
    let pool = &state.db;
    if is_cancelled(cancel_rx) {
        return Err(SyncStepError::Cancelled);
    }
    let client = http_client(state).await.map_err(SyncStepError::Failed)?;

    let mut fetched_items = match list.provider.as_str() {
        "mdblist" => fetch_mdblist_items(&client, list, snap.has_proxy)
            .await
            .map_err(SyncStepError::Failed)?,
        "tmdb_list" => {
            fetch_tmdb_list_items(
                state,
                &client,
                list,
                snap.tmdb_api_key.as_deref(),
                snap.tmdb_api_base_override.as_deref(),
                snap.has_proxy,
                &snap.preferred_language,
                cancel_rx,
            )
            .await?
        }
        "trakt_list" => {
            let creds = resolve_trakt_credentials(state)
                .await
                .map_err(SyncStepError::Failed)?;
            snap.trakt_client_id = Some(creds.client_id.clone());
            fetch_trakt_list_items(&creds, &client, list, snap.has_proxy, cancel_rx).await?
        }
        other => {
            return Err(SyncStepError::Failed(AppError::ValidationError(format!(
                "不支持的外部榜单来源: {other}"
            ))));
        }
    };

    if is_cancelled(cancel_rx) {
        return Err(SyncStepError::Cancelled);
    }

    let effective_library_ids =
        physical_library_ids(pool, list.source_library_ids.as_deref(), None, None).await?;

    if matches!(list.provider.as_str(), "mdblist" | "trakt_list") {
        let existing_items = external_lists::list_items(pool, list.id).await?;
        merge_existing_enriched_metadata(&mut fetched_items, &existing_items);

        if list.show_missing_items
            && let Some(api_key) = snap.tmdb_api_key.as_deref()
        {
            enrich_missing_mdblist_items(
                state,
                &client,
                list.id,
                &effective_library_ids,
                api_key,
                snap.tmdb_api_base_override.as_deref(),
                snap.has_proxy,
                &snap.preferred_language,
                &mut fetched_items,
                cancel_rx,
            )
            .await?;
        }
    }

    if is_cancelled(cancel_rx) {
        return Err(SyncStepError::Cancelled);
    }

    // The unique position keys are available before publication. Match once
    // without committing an intermediate list or holding row locks across I/O.
    fetched_items.sort_by_key(|item| item.position);
    let entries = fetched_items;
    let matched_map = external_lists::match_items_to_local_versions(
        pool,
        &entries,
        &effective_library_ids,
        VisibilityPolicy::default(),
    )
    .await?;

    let total_entries = entries.len();
    let matched_entries = matched_map.len();
    let replacement = planned_collection_replacement(list, &entries, &matched_map);
    if is_cancelled(cancel_rx) {
        return Err(SyncStepError::Cancelled);
    }
    let (list, synced_collection_items) = external_lists::publish_sync(
        pool,
        list,
        SyncChange::Fetched {
            items: &entries,
            matched: i32::try_from(matched_entries).unwrap_or(i32::MAX),
            versions: replacement.as_deref(),
            at: Utc::now(),
        },
    )
    .await?;

    state.media_cache.invalidate_media_read_cache().await;

    Ok(ListOutcome {
        list,
        total_entries,
        matched_entries,
        synced_collection_items,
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
    let eligible_items: Vec<_> = external_lists::list_item_stubs(pool, list.id)
        .await?
        .into_iter()
        .filter(|item| matches_collection_type(&item.media_type, &list.collection_type))
        .take(resolve_max_items(list.max_items))
        .collect();
    let matched_map = external_lists::match_items_to_local_versions(
        pool,
        &eligible_items,
        &effective_library_ids,
        VisibilityPolicy::default(),
    )
    .await?;
    Ok(external_lists::LocalMatches {
        total: i32::try_from(eligible_items.len()).unwrap_or(i32::MAX),
        matched: i32::try_from(matched_map.len()).unwrap_or(i32::MAX),
        versions: planned_collection_replacement(list, &eligible_items, &matched_map),
    })
}

pub(super) async fn run_locked(
    state: &LibraryAdmin,
    list: &ExternalListRow,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> AppResult<Option<ListOutcome>> {
    let mut snap = load_runtime_sync_snapshot(state).await;

    match sync_external_list_inner(state, list, &mut snap, cancel_rx).await {
        Ok(outcome) => Ok(Some(outcome)),
        Err(SyncStepError::Cancelled) => Ok(None),
        Err(SyncStepError::Failed(err)) => {
            // A lost commit acknowledgement can still mean publication succeeded.
            state.media_cache.invalidate_media_read_cache().await;
            let mut secrets: Vec<&str> = Vec::new();
            if let Some(key) = snap.tmdb_api_key.as_deref() {
                secrets.push(key);
            }
            if let Some(trakt_key) = snap.trakt_client_id.as_deref() {
                secrets.push(trakt_key);
            }
            if let Some(proxy) = snap.http_proxy.as_deref() {
                secrets.push(proxy);
            }
            let redacted = redact_error_secrets(&err.to_string(), &secrets);
            let err_msg = truncate_error_message(&redacted, MAX_ERROR_MESSAGE_CHARS);
            if let Err(status_err) =
                external_lists::publish_sync(&state.db, list, SyncChange::Failed(&err_msg)).await
            {
                warn!(
                    list_id = list.id,
                    %status_err,
                    "Failed to record external list sync error status"
                );
            }
            Err(err)
        }
    }
}

pub async fn sync_due_external_lists_cancelable(
    state: &LibraryAdmin,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> AppResult<(usize, usize)> {
    let due_lists = external_lists::list_due_for_refresh(&state.db, Utc::now()).await?;
    let mut succeeded = 0usize;
    let mut failed = 0usize;

    for list in due_lists {
        if is_cancelled(cancel_rx) {
            info!(
                succeeded,
                failed, "Cancelled scheduled external list sync between lists"
            );
            break;
        }
        match execute(
            state,
            ListAction::Sync {
                id: list.id,
                cancel: cancel_rx,
            },
        )
        .await
        {
            Ok(Some(outcome)) => {
                succeeded += 1;
                info!(
                    list_id = list.id,
                    name = %list.name,
                    total = outcome.total_entries,
                    matched = outcome.matched_entries,
                    "Synced due external list"
                );
            }
            Ok(None) => {
                info!(
                    list_id = list.id,
                    name = %list.name,
                    "Cancelled scheduled external list sync"
                );
                break;
            }
            Err(error) => {
                failed += 1;
                warn!(
                    list_id = list.id,
                    name = %list.name,
                    %error,
                    "Failed to sync due external list"
                );
            }
        }
    }

    Ok((succeeded, failed))
}
