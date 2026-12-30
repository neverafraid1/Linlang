use std::sync::OnceLock;

use crate::error::AppResult;
use emby_core::{
    concurrency::KeyedAsyncLocks,
    virtual_library::{VirtualLibraryConfig, VirtualLibraryMode, VirtualWatchedFilter},
};
use emby_db::repo::items::ItemQuery;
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
    let config = VirtualLibraryConfig::from_persisted(raw).map_err(|_| {
        crate::error::AppError::InternalError("Invalid persisted smart collection rule".into())
    })?;
    if config.mode != VirtualLibraryMode::Rules
        || config.watched_filter != VirtualWatchedFilter::Any
    {
        return Err(crate::error::AppError::InternalError(
            "Smart collections require a global rule".into(),
        ));
    }
    Ok(config)
}

const DEFAULT_SMART_COLLECTION_MAX_ITEMS: i64 = 200;
const MAX_SMART_COLLECTION_MAX_ITEMS: i64 = 500;

pub(super) async fn evaluate_smart_collection_matched_ids(
    pool: &emby_db::PgPool,
    collection_id: i64,
    collection_type: &str,
    config: &VirtualLibraryConfig,
) -> AppResult<Vec<i64>> {
    let effective_source_ids = physical_library_ids(
        pool,
        (!config.source_library_ids.is_empty()).then_some(config.source_library_ids.as_slice()),
        None,
        Some(collection_type),
    )
    .await?;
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

/// Re-evaluate and synchronize all rule-based smart collections (`BoxSet`s),
/// returning the number of successfully synchronized collections.
pub async fn refresh_all_smart_collections(
    pool: &emby_db::PgPool,
    cache: &emby_catalog::MediaReadCache,
    cancel: Option<&tokio::sync::watch::Receiver<bool>>,
) -> AppResult<usize> {
    let ids = emby_db::repo::smart_collections::list_ids(pool).await?;
    let mut refreshed = 0usize;
    let mut first_failure = None;
    for id in ids {
        match super::service::sync_rule(pool, cache, id, cancel).await {
            Ok(true) => refreshed += 1,
            Ok(false) => break,
            // Another administrator can remove the rule after list_ids.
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
    first_failure.map_or(Ok(refreshed), Err)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[tokio::test]
    async fn cancelling_while_a_manual_sync_owns_the_rule_skips_scheduled_work() {
        let pool = emby_db::PgPool::connect_lazy("postgres://localhost/unused").unwrap();
        pool.close().await;
        let cache = emby_catalog::MediaReadCache::new(None);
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
}
