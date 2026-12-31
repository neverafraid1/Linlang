use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicBool, Ordering},
};

use crate::error::AppResult;
use emby_core::{
    concurrency::KeyedAsyncLocks,
    virtual_library::{VirtualLibraryConfig, VirtualLibraryMode, VirtualWatchedFilter},
};
use emby_db::{models::SmartCollectionRow, repo::items::ItemQuery};
use serde_json::Value;

use emby_catalog::virtual_libraries::{apply_rules, physical_library_ids};

static SMART_COLLECTION_SYNC_LOCKS: OnceLock<KeyedAsyncLocks<i64>> = OnceLock::new();

pub(super) async fn lock_smart_collection_sync(
    collection_id: i64,
) -> tokio::sync::OwnedMutexGuard<()> {
    SMART_COLLECTION_SYNC_LOCKS
        .get_or_init(KeyedAsyncLocks::default)
        .lock_for(collection_id)
        .lock_owned()
        .await
}

pub fn parse_smart_collection_config(raw: &Value) -> AppResult<VirtualLibraryConfig> {
    let config = VirtualLibraryConfig::from_persisted(raw)
        .map_err(|error| crate::error::AppError::InternalError(error.to_string()))?;
    if config.mode != VirtualLibraryMode::Rules
        || config.watched_filter != VirtualWatchedFilter::Any
    {
        return Err(crate::error::AppError::InternalError(
            "智能合集仅支持全局条件规则，请检查 Mode 和 WatchedFilter".into(),
        ));
    }
    Ok(config)
}

#[derive(Clone, Copy, Debug)]
pub struct AffectedPhysicalLibrary<'a> {
    pub library_id: i64,
    pub library_type: &'a str,
}

fn physical_library_matches_collection_type(lib_type: &str, collection_type: &str) -> bool {
    let normalized_lib = lib_type.trim().to_ascii_lowercase();
    if matches!(normalized_lib.as_str(), "music" | "playlists" | "boxsets") {
        return false;
    }
    match collection_type.trim().to_ascii_lowercase().as_str() {
        "movies" => normalized_lib != "tvshows",
        "tvshows" => normalized_lib != "movies",
        _ => true,
    }
}

fn effective_sources_from_preload(
    preloaded: &[(i64, String)],
    source_ids: &[i64],
    collection_type: &str,
) -> Option<Vec<i64>> {
    if source_ids.is_empty() {
        return Some(
            preloaded
                .iter()
                .filter(|(_, kind)| physical_library_matches_collection_type(kind, collection_type))
                .map(|(id, _)| *id)
                .collect(),
        );
    }
    // Fall back to a live query if a rule was edited mid-pass to reference a
    // brand-new physical library absent from the batch-start snapshot.
    if source_ids
        .iter()
        .any(|sid| !preloaded.iter().any(|(id, _)| id == sid))
    {
        return None;
    }
    Some(
        preloaded
            .iter()
            .filter(|(id, _)| source_ids.contains(id))
            .map(|(id, _)| *id)
            .collect(),
    )
}

fn rule_affected_by_physical_libraries(
    row: &SmartCollectionRow,
    preloaded_physical: &[(i64, String)],
    affected: &[AffectedPhysicalLibrary<'_>],
) -> bool {
    if affected.is_empty() {
        return false;
    }
    let Ok(config) = parse_smart_collection_config(&row.config) else {
        // Never skip a damaged persisted rule; surface the validation error.
        return true;
    };
    if !config.source_library_ids.is_empty() {
        if affected
            .iter()
            .any(|lib| config.source_library_ids.contains(&lib.library_id))
        {
            return true;
        }
        return row.matched_count > 0
            && config
                .source_library_ids
                .iter()
                .any(|sid| !preloaded_physical.iter().any(|(id, _)| id == sid));
    }
    affected.iter().any(|lib| {
        if physical_library_matches_collection_type(lib.library_type, &row.collection_type) {
            return true;
        }
        match preloaded_physical
            .iter()
            .find(|(id, _)| *id == lib.library_id)
        {
            None => true,
            Some((_, current_type)) => {
                physical_library_matches_collection_type(current_type, &row.collection_type)
            }
        }
    })
}

const DEFAULT_SMART_COLLECTION_MAX_ITEMS: i64 = 200;
const MAX_SMART_COLLECTION_MAX_ITEMS: i64 = 500;

pub(super) async fn evaluate_smart_collection_matched_ids(
    pool: &emby_db::PgPool,
    collection_id: i64,
    collection_type: &str,
    config: &VirtualLibraryConfig,
    preloaded_physical: Option<&[(i64, String)]>,
    enable_pinyin_sort: bool,
) -> AppResult<Vec<i64>> {
    let effective_source_ids = match preloaded_physical.and_then(|libs| {
        effective_sources_from_preload(libs, &config.source_library_ids, collection_type)
    }) {
        Some(ids) => ids,
        None => {
            physical_library_ids(
                pool,
                (!config.source_library_ids.is_empty())
                    .then_some(config.source_library_ids.as_slice()),
                None,
                Some(collection_type),
            )
            .await?
        }
    };
    if effective_source_ids.is_empty() {
        return Ok(Vec::new());
    }
    let effective_max_items = config
        .max_items
        .unwrap_or(DEFAULT_SMART_COLLECTION_MAX_ITEMS)
        .clamp(1, MAX_SMART_COLLECTION_MAX_ITEMS);
    let mut eval_config = config.clone();
    eval_config.mode = VirtualLibraryMode::Rules;
    eval_config.watched_filter = VirtualWatchedFilter::Any;
    eval_config.max_items = Some(effective_max_items);
    let mut query = ItemQuery {
        enable_pinyin_sort,
        user_id: None,
        start_index: 0,
        limit: Some(effective_max_items),
        collapse_media_versions: true,
        group_virtual_pool_by_content: true,
        skip_total_count: true,
        ..Default::default()
    };
    apply_rules(
        pool,
        collection_id,
        collection_type,
        &eval_config,
        effective_source_ids,
        None,
        &mut query,
        false,
    )
    .await?;
    emby_db::repo::items::query_ordered_version_ids(pool, &query)
        .await
        .map_err(Into::into)
}

/// Shared Dekker handoff state between a batch refresh caller and each
/// owned `jobs.run_owned` publish task so cache invalidation can never be lost
/// if the caller future cancels/drops while an owned publish is still in flight.
pub(super) struct BatchInvalidationState {
    cache: emby_catalog::MediaReadCache,
    dirty: AtomicBool,
    owner_dropped: AtomicBool,
}

impl BatchInvalidationState {
    #[cfg(test)]
    pub(super) fn new_for_test(cache: emby_catalog::MediaReadCache) -> Arc<Self> {
        Arc::new(Self {
            cache,
            dirty: AtomicBool::new(false),
            owner_dropped: AtomicBool::new(false),
        })
    }

    #[cfg(test)]
    pub(super) fn is_dirty(&self) -> bool {
        self.dirty.load(Ordering::Acquire)
    }

    pub(super) async fn mark_dirty_and_invalidate_if_orphaned(&self) {
        self.dirty.store(true, Ordering::SeqCst);
        if self.owner_dropped.load(Ordering::SeqCst) && self.dirty.swap(false, Ordering::AcqRel) {
            self.cache.invalidate_media_read_cache().await;
        }
    }
}

/// Guarantees a single owned cache invalidation once any rule in a batch
/// commits changes, even on partial failure, cancellation, or early drop.
struct BatchInvalidationGuard {
    state: Arc<BatchInvalidationState>,
    jobs: Option<crate::runtime::JobRuntime>,
    flushed: bool,
}

impl BatchInvalidationGuard {
    fn new(cache: emby_catalog::MediaReadCache, jobs: Option<crate::runtime::JobRuntime>) -> Self {
        Self {
            state: Arc::new(BatchInvalidationState {
                cache,
                dirty: AtomicBool::new(false),
                owner_dropped: AtomicBool::new(false),
            }),
            jobs,
            flushed: false,
        }
    }

    fn shared_state(&self) -> Arc<BatchInvalidationState> {
        Arc::clone(&self.state)
    }

    async fn flush(mut self) {
        self.flushed = true;
        self.state.owner_dropped.store(true, Ordering::SeqCst);
        if !self.state.dirty.swap(false, Ordering::AcqRel) {
            return;
        }
        let cache = self.state.cache.clone();
        if let Some(jobs) = self.jobs.clone() {
            let fallback = self.state.cache.clone();
            if jobs
                .run_owned(async move {
                    cache.invalidate_media_read_cache().await;
                    Ok::<_, crate::AppError>(())
                })
                .await
                .is_err()
            {
                fallback.invalidate_media_read_cache().await;
            }
        } else {
            cache.invalidate_media_read_cache().await;
        }
    }
}

impl Drop for BatchInvalidationGuard {
    fn drop(&mut self) {
        if self.flushed {
            return;
        }
        self.state.owner_dropped.store(true, Ordering::SeqCst);
        if !self.state.dirty.swap(false, Ordering::AcqRel) {
            return;
        }
        if let Some(jobs) = &self.jobs {
            let cache = self.state.cache.clone();
            if jobs
                .spawn_owned(async move {
                    cache.invalidate_media_read_cache().await;
                })
                .is_ok()
            {
                return;
            }
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let fallback = self.state.cache.clone();
            handle.spawn(async move {
                fallback.invalidate_media_read_cache().await;
            });
        }
    }
}

/// Re-evaluate and synchronize all rule-based smart collections (`BoxSet`s),
/// returning the number of successfully synchronized collections.
pub async fn refresh_all_smart_collections(
    jobs: Option<&crate::runtime::JobRuntime>,
    pool: &emby_db::PgPool,
    cache: &emby_catalog::MediaReadCache,
    enable_pinyin_sort: bool,
    cancel: Option<&tokio::sync::watch::Receiver<bool>>,
) -> AppResult<usize> {
    refresh_smart_collections_scoped(jobs, pool, cache, enable_pinyin_sort, None, cancel).await
}

/// Re-evaluate only smart collections whose explicit or automatic physical
/// sources intersect `affected`, preloading physical libraries once and
/// issuing a single owned cache invalidation at batch end if anything changed.
pub async fn refresh_smart_collections_for_libraries(
    jobs: &crate::runtime::JobRuntime,
    pool: &emby_db::PgPool,
    cache: &emby_catalog::MediaReadCache,
    enable_pinyin_sort: bool,
    affected: &[AffectedPhysicalLibrary<'_>],
    cancel: Option<&tokio::sync::watch::Receiver<bool>>,
) -> AppResult<usize> {
    if affected.is_empty() {
        return Ok(0);
    }
    refresh_smart_collections_scoped(
        Some(jobs),
        pool,
        cache,
        enable_pinyin_sort,
        Some(affected),
        cancel,
    )
    .await
}

async fn refresh_smart_collections_scoped(
    jobs: Option<&crate::runtime::JobRuntime>,
    pool: &emby_db::PgPool,
    cache: &emby_catalog::MediaReadCache,
    enable_pinyin_sort: bool,
    affected: Option<&[AffectedPhysicalLibrary<'_>]>,
    cancel: Option<&tokio::sync::watch::Receiver<bool>>,
) -> AppResult<usize> {
    if cancel.is_some_and(|rx| *rx.borrow()) {
        return Ok(0);
    }
    let rows = emby_db::repo::smart_collections::list_all(pool).await?;
    if rows.is_empty() {
        return Ok(0);
    }
    let preloaded_physical = emby_db::repo::libraries::physical_sources(pool, None, None).await?;
    let candidate_ids: Vec<i64> = rows
        .into_iter()
        .filter(|row| {
            affected.is_none_or(|libs| {
                rule_affected_by_physical_libraries(row, &preloaded_physical, libs)
            })
        })
        .map(|row| row.collection_id)
        .collect();
    if candidate_ids.is_empty() {
        return Ok(0);
    }

    let invalidation = BatchInvalidationGuard::new(cache.clone(), jobs.cloned());
    let shared_invalidation = invalidation.shared_state();
    let mut refreshed = 0usize;
    let mut first_failure = None;
    for id in candidate_ids {
        match super::service::sync_rule_deferred(
            jobs,
            pool,
            id,
            Some(&preloaded_physical),
            enable_pinyin_sort,
            Some(&shared_invalidation),
            cancel,
        )
        .await
        {
            Ok(true) => refreshed += 1,
            Ok(false) => break,
            // Another administrator can remove the rule after list_all.
            Err(crate::AppError::NotFound(_)) => continue,
            Err(error) => {
                tracing::warn!(
                    collection_id = id,
                    %error,
                    "Failed to refresh smart collection"
                );
                first_failure.get_or_insert(error);
            }
        }
    }
    invalidation.flush().await;
    first_failure.map_or(Ok(refreshed), Err)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample_rule(
        collection_id: i64,
        collection_type: &str,
        config: Value,
        matched_count: i32,
    ) -> SmartCollectionRow {
        let now = chrono::Utc::now();
        SmartCollectionRow {
            collection_id,
            name: format!("rule-{collection_id}"),
            overview: None,
            collection_type: collection_type.into(),
            config,
            matched_count,
            last_synced_at: Some(now),
            created_at: now,
            updated_at: now,
        }
    }

    #[tokio::test]
    async fn cancelling_while_a_manual_sync_owns_the_rule_skips_scheduled_work() {
        let pool = emby_db::PgPool::connect_lazy("postgres://localhost/unused").unwrap();
        pool.close().await;
        let cache = emby_catalog::MediaReadCache::new();
        let (stop, cancel) = tokio::sync::watch::channel(false);
        let _manual = lock_smart_collection_sync(-1).await;
        let mut refresh = std::pin::pin!(super::super::service::sync_rule(
            &pool,
            &cache,
            -1,
            Some(&cancel)
        ));
        assert!(futures_util::poll!(&mut refresh).is_pending());
        stop.send_replace(true);
        assert!(!refresh.await.unwrap());
    }

    #[test]
    fn smart_collection_rejects_damaged_and_per_viewer_rules() {
        for raw in [
            json!(null),
            json!({}),
            json!({"Mode":"rules","MaxItems":0}),
            json!({"Mode":"rules","WatchedFilter":"played"}),
            json!({"Mode":"taste_recommend"}),
            json!({"Mode":"external_list","ExternalListId":7}),
        ] {
            assert!(parse_smart_collection_config(&raw).is_err(), "{raw}");
        }
        assert!(parse_smart_collection_config(&json!({"Mode":"rules","Genres":["Drama"]})).is_ok());
    }

    #[test]
    fn post_scan_pruning_respects_explicit_automatic_removed_and_damaged_rules() {
        let physical = vec![
            (10, "movies".to_owned()),
            (11, "movies".to_owned()),
            (20, "tvshows".to_owned()),
            (30, "mixed".to_owned()),
            (40, "music".to_owned()),
        ];
        let affected_movies = [AffectedPhysicalLibrary {
            library_id: 10,
            library_type: "movies",
        }];
        let affected_music = [AffectedPhysicalLibrary {
            library_id: 40,
            library_type: "music",
        }];

        // Explicit source matching affected library -> included.
        let explicit_hit = sample_rule(
            1,
            "tvshows",
            json!({"Mode":"rules","SourceLibraryIds":[10]}),
            1,
        );
        assert!(rule_affected_by_physical_libraries(
            &explicit_hit,
            &physical,
            &affected_movies
        ));

        // Explicit source pointing only to another live library -> pruned.
        let explicit_miss = sample_rule(
            2,
            "movies",
            json!({"Mode":"rules","SourceLibraryIds":[11]}),
            1,
        );
        assert!(!rule_affected_by_physical_libraries(
            &explicit_miss,
            &physical,
            &affected_movies
        ));

        // Explicit source referencing a removed library with existing matches -> included.
        let removed_source = sample_rule(
            3,
            "movies",
            json!({"Mode":"rules","SourceLibraryIds":[999]}),
            2,
        );
        assert!(rule_affected_by_physical_libraries(
            &removed_source,
            &physical,
            &affected_movies
        ));

        // Automatic sources: movies rule matches movies scan, tvshows rule is pruned, mixed matches.
        let auto_movies = sample_rule(4, "movies", json!({"Mode":"rules"}), 0);
        let auto_tv = sample_rule(5, "tvshows", json!({"Mode":"rules"}), 0);
        let auto_mixed = sample_rule(6, "mixed", json!({"Mode":"rules"}), 0);
        assert!(rule_affected_by_physical_libraries(
            &auto_movies,
            &physical,
            &affected_movies
        ));
        assert!(!rule_affected_by_physical_libraries(
            &auto_tv,
            &physical,
            &affected_movies
        ));
        assert!(rule_affected_by_physical_libraries(
            &auto_mixed,
            &physical,
            &affected_movies
        ));

        // Music libraries never feed automatic video smart collections.
        assert!(!rule_affected_by_physical_libraries(
            &auto_movies,
            &physical,
            &affected_music
        ));
        assert!(!rule_affected_by_physical_libraries(
            &auto_mixed,
            &physical,
            &affected_music
        ));

        // Damaged rule is never silently skipped.
        let damaged = sample_rule(7, "tvshows", json!({"Mode":"rules","MaxItems":0}), 0);
        assert!(rule_affected_by_physical_libraries(
            &damaged,
            &physical,
            &affected_music
        ));
    }

    #[tokio::test]
    async fn batch_invalidation_guard_invalidates_once_only_when_dirty() {
        let cache = emby_catalog::MediaReadCache::new();
        let initial = cache.media_read_cache_epoch();

        // Clean batch produces zero invalidations.
        let clean = BatchInvalidationGuard::new(cache.clone(), None);
        clean.flush().await;
        assert_eq!(cache.media_read_cache_epoch(), initial);

        // Dirty batch produces a single invalidation on flush.
        let dirty_guard = BatchInvalidationGuard::new(cache.clone(), None);
        dirty_guard
            .shared_state()
            .mark_dirty_and_invalidate_if_orphaned()
            .await;
        dirty_guard.flush().await;
        assert_eq!(cache.media_read_cache_epoch(), initial + 1);

        // If caller drops before owned publish marks dirty, owned publish still
        // invalidates once via the Dekker handoff.
        let orphaned_guard = BatchInvalidationGuard::new(cache.clone(), None);
        let shared = orphaned_guard.shared_state();
        drop(orphaned_guard);
        assert_eq!(cache.media_read_cache_epoch(), initial + 1);
        shared.mark_dirty_and_invalidate_if_orphaned().await;
        assert_eq!(cache.media_read_cache_epoch(), initial + 2);
    }
}
