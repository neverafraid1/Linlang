use super::*;
use emby_db::repo::external_lists::SyncChange;

use emby_catalog::{charts::select_chart_window, virtual_libraries::physical_library_ids};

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

/// Both an upstream sync and an edit of an existing list apply the same
/// source, item-type and rank limits as browsing the chart.
async fn match_window(
    pool: &emby_db::PgPool,
    list: &ExternalListRow,
    libraries: &[i64],
    entries: &[impl external_lists::MatchEntry + Sync],
) -> emby_db::DbResult<external_lists::LocalMatches> {
    let policy = VisibilityPolicy::default();
    let matches =
        external_lists::match_items_to_local_targets(pool, entries, libraries, policy).await?;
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

    let fetched = match list.provider.as_str() {
        "mdblist" => fetch_mdblist_items(&client, list, snap.has_proxy)
            .await
            .map_err(SyncStepError::Failed),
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
            .await
        }
        "trakt_list" => {
            let creds = resolve_trakt_credentials(state)
                .await
                .map_err(SyncStepError::Failed)?;
            snap.trakt_client_id = Some(creds.client_id.clone());
            fetch_trakt_list_items(&creds, &client, list, snap.has_proxy, cancel_rx).await
        }
        other => {
            return Err(SyncStepError::Failed(AppError::ValidationError(format!(
                "不支持的外部榜单来源: {other}"
            ))));
        }
    };

    // A stop while the upstream request was in flight discards its response,
    // including a transport/parse error. No database operation is abandoned.
    if is_cancelled(cancel_rx) {
        return Err(SyncStepError::Cancelled);
    }
    let mut fetched_items = fetched?;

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
    let entries = select_chart_window(list, fetched_items);
    let matches = match_window(pool, list, &effective_library_ids, &entries).await?;
    if is_cancelled(cancel_rx) {
        return Err(SyncStepError::Cancelled);
    }
    let published = external_lists::publish_sync(
        pool,
        list,
        SyncChange::Fetched {
            items: &entries,
            matched: matches.matched,
            versions: matches.versions.as_deref(),
            at: Utc::now(),
        },
    )
    .await;
    // Invalidate only at the publication boundary, including a lost commit
    // acknowledgement. Fetch failures cannot have changed the media snapshot.
    state.media_cache.invalidate_media_read_cache().await;
    let (list, synced_collection_items) = published?;

    Ok(ListOutcome {
        list,
        total_entries: entries.len(),
        matched_entries: matches.matched as usize,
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
    let entries = select_chart_window(list, external_lists::list_item_stubs(pool, list.id).await?);
    Ok(match_window(pool, list, &effective_library_ids, &entries).await?)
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
    let at = Utc::now();
    let due_ids = external_lists::due_ids(&state.db, at).await?;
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
        match execute(
            state,
            ListAction::SyncDue {
                id,
                at,
                cancel: cancel_rx,
            },
        )
        .await
        {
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
