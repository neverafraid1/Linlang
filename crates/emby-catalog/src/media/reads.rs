use super::{
    DetailCacheScope, LocalItemDetailCacheValue, MediaReadCache, PersonPage, flights::Claim,
};
use crate::detail::SharedDetail;
use bytes::Bytes;
use emby_db::{DbError, DbResult};
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

/// Business failures shared by concurrent reads. Keep the original driver or
/// I/O error on the owner, which logs it. No waiter retries a failed query.
#[derive(Clone, Debug)]
pub enum MediaReadFailure {
    MissingShow,
    InvalidMediaId,
    InvalidBrowseFilter(String),
    NotFound(String),
    Conflict(String),
    ValidationError(String),
    InternalError,
}

impl From<&DbError> for MediaReadFailure {
    fn from(error: &DbError) -> Self {
        match error {
            DbError::NotFound(msg) => Self::NotFound(msg.clone()),
            DbError::Conflict(msg) => Self::Conflict(msg.clone()),
            DbError::ValidationError(msg) => Self::ValidationError(msg.clone()),
            _ => Self::InternalError,
        }
    }
}

impl From<MediaReadFailure> for DbError {
    fn from(error: MediaReadFailure) -> Self {
        match error {
            MediaReadFailure::NotFound(msg) => Self::NotFound(msg),
            MediaReadFailure::Conflict(msg) => Self::Conflict(msg),
            MediaReadFailure::ValidationError(msg) => Self::ValidationError(msg),
            _ => Self::InternalError("Shared catalog read failed".into()),
        }
    }
}

fn person_directory_flight_key(
    epoch: u64,
    scope: &[i64],
    sort_by_date_created: bool,
    descending: bool,
    start: i64,
    limit: i64,
    fields: emby_db::repo::people::PersonListFields,
) -> String {
    format!("{epoch}:{scope:?}:{sort_by_date_created}:{descending}:{start}:{limit}:{fields:?}")
}

impl MediaReadCache {
    /// Readers of the same directory page can share one SQL snapshot. Do not
    /// retain the result: profile edits and credits can change between requests.
    #[allow(clippy::too_many_arguments)]
    pub async fn person_directory_page(
        &self,
        pool: &emby_db::PgPool,
        libraries: &[i64],
        sort_by_date_created: bool,
        descending: bool,
        start: i64,
        limit: i64,
        fields: emby_db::repo::people::PersonListFields,
    ) -> DbResult<PersonPage> {
        let mut scope = libraries.to_vec();
        scope.sort_unstable();
        scope.dedup();
        let owner = loop {
            let epoch = self.catalog_media_cache_epoch();
            let key = person_directory_flight_key(
                epoch,
                &scope,
                sort_by_date_created,
                descending,
                start,
                limit,
                fields,
            );
            match self.person_pages.claim(key) {
                Claim::Load(owner) => break owner,
                Claim::Wait(wait) => {
                    if let Some(result) = wait.result().await {
                        return Ok(Arc::unwrap_or_clone(result?));
                    }
                }
            }
        };
        let result = if sort_by_date_created {
            emby_db::repo::people::list_person_page_fast_by_date(
                pool, &scope, descending, start, limit, fields,
            )
            .await
        } else {
            emby_db::repo::taxonomy::list_person_page_fast(
                pool, &scope, descending, start, limit, fields,
            )
            .await
        }
        .map(Arc::new);
        owner.publish(result.as_ref().map(Arc::clone).map_err(Into::into));
        result.map(Arc::unwrap_or_clone)
    }

    /// Single-flight, observer-independent typed shared detail lookup.
    pub(crate) async fn shared_detail(
        &self,
        id: i64,
        epoch: u64,
        load: impl Future<Output = DbResult<Arc<SharedDetail>>>,
    ) -> DbResult<(Arc<SharedDetail>, bool)> {
        use crate::detail::{ITEM_DETAIL_SHARED_CACHE_TTL as ttl, shared_item_detail_cache_key};
        if let Some(detail) = self.cached_shared_detail(id) {
            return Ok((detail, true));
        }
        let owner = loop {
            match self.shared_details.claim(format!("{epoch}:{id}")) {
                Claim::Load(owner) => break owner,
                Claim::Wait(wait) => {
                    // The owner was cancelled. Claim again only when no result
                    // was produced. A completed database error is terminal.
                    let Some(result) = wait.result().await else {
                        continue;
                    };
                    return Ok((result?, false));
                }
            }
        };
        if let Some(detail) = self.cached_shared_detail(id) {
            owner.publish(Ok(Arc::clone(&detail)));
            return Ok((detail, true));
        }
        let detail = match load.await {
            Ok(detail) => detail,
            Err(err) => {
                owner.publish(Err((&err).into()));
                return Err(err);
            }
        };
        if self.admits(detail.estimated_bytes) {
            self.insert_local_item_detail_cache(
                shared_item_detail_cache_key(id),
                LocalItemDetailCacheValue::SharedDetail(Arc::clone(&detail)),
                None,
                ttl,
                Some(epoch),
                None,
            );
        }
        owner.publish(Ok(Arc::clone(&detail)));
        Ok((detail, false))
    }

    pub async fn user_media_bytes<E>(
        &self,
        local_key: &str,
        epoch: (u64, u64),
        ttl: Duration,
        validate_hit: impl Future<Output = Result<(), E>>,
        encode_error: impl FnOnce(serde_json::Error) -> E,
        compute: impl AsyncFnOnce() -> Result<Value, E>,
    ) -> Result<Bytes, E>
    where
        E: From<MediaReadFailure>,
        MediaReadFailure: for<'e> From<&'e E>,
    {
        self.user_media_bytes_scoped(
            local_key,
            epoch,
            ttl,
            validate_hit,
            encode_error,
            || async move { compute().await.map(|value| (value, None)) },
        )
        .await
    }

    pub async fn user_media_bytes_scoped<E>(
        &self,
        local_key: &str,
        epoch: (u64, u64),
        ttl: Duration,
        validate_hit: impl Future<Output = Result<(), E>>,
        encode_error: impl FnOnce(serde_json::Error) -> E,
        compute: impl AsyncFnOnce() -> Result<(Value, Option<DetailCacheScope>), E>,
    ) -> Result<Bytes, E>
    where
        E: From<MediaReadFailure>,
        MediaReadFailure: for<'e> From<&'e E>,
    {
        if let Some(bytes) = self.cached_item_detail_response_locally(local_key) {
            validate_hit.await?;
            return Ok(bytes);
        }
        let owner = loop {
            match self
                .responses
                .claim(format!("response:{}:{}:{local_key}", epoch.0, epoch.1))
            {
                Claim::Load(owner) => break owner,
                Claim::Wait(wait) => {
                    let Some(result) = wait.result().await else {
                        continue;
                    };
                    let bytes = result?;
                    validate_hit.await?;
                    return Ok(bytes);
                }
            }
        };
        if let Some(bytes) = self.cached_item_detail_response_locally(local_key) {
            owner.publish(Ok(bytes.clone()));
            validate_hit.await?;
            return Ok(bytes);
        }
        let (bytes, scope) = match compute().await.and_then(|(value, scope)| {
            serde_json::to_vec(&value)
                .map(|data| (Bytes::from(data), scope))
                .map_err(encode_error)
        }) {
            Ok(result) => result,
            Err(err) => {
                owner.publish(Err((&err).into()));
                return Err(err);
            }
        };
        self.cache_item_detail_response_locally_for_user_if_current_scoped(
            local_key.to_owned(),
            bytes.clone(),
            scope.as_ref(),
            ttl,
            epoch,
        );
        owner.publish(Ok(bytes.clone()));
        Ok(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        task::{Context, Waker},
    };
    use tokio::sync::Notify;

    fn sample_detail(id: i64, bytes: usize) -> Arc<SharedDetail> {
        Arc::new(SharedDetail {
            item_id: id,
            entity_id: id * 10,
            library_id: 10,
            content_id: id * 100,
            item_type: "Movie".into(),
            retry_probe: false,
            sibling_version_ids: vec![id],
            dto: Default::default(),
            estimated_bytes: bytes,
        })
    }

    #[tokio::test]
    async fn one_load_for_a_hundred_viewers_even_when_the_payload_is_too_large() -> DbResult<()> {
        let mut cache = MediaReadCache::new();
        cache.set_byte_limits(8, 2);
        let loads = AtomicUsize::new(0);
        let release = Notify::new();
        let read = || {
            cache.shared_detail(1, 0, async {
                loads.fetch_add(1, Ordering::Relaxed);
                release.notified().await;
                Ok(sample_detail(1, 64))
            })
        };
        let mut requests: Vec<_> = (0..100).map(|_| Box::pin(read())).collect();
        for request in &mut requests {
            assert!(
                request
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
        }
        assert_eq!(loads.load(Ordering::Relaxed), 1);
        release.notify_one();
        for request in requests {
            assert_eq!(request.await?.0.item_id, 1);
        }
        assert!(cache.cached_shared_detail(1).is_none());
        Ok(())
    }

    #[tokio::test]
    async fn failed_read_releases_followers_and_allows_new_load() -> DbResult<()> {
        let cache = MediaReadCache::new();
        let release = Notify::new();
        let mut first = std::pin::pin!(cache.shared_detail(7, 0, async {
            release.notified().await;
            Err(emby_db::DbError::InternalError("failed".into()))
        }));
        let mut other =
            std::pin::pin!(cache.shared_detail(7, 0, async { panic!("duplicate load") }));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(first.as_mut().poll(&mut cx).is_pending());
        assert!(other.as_mut().poll(&mut cx).is_pending());
        release.notify_one();
        assert!(first.await.is_err());
        assert!(other.await.is_err());
        let fresh = cache
            .shared_detail(7, 0, async { Ok(sample_detail(7, 64)) })
            .await?;
        assert_eq!(fresh.0.item_id, 7);
        Ok(())
    }

    #[tokio::test]
    async fn dropped_owner_hands_off_the_uncached_response() -> DbResult<()> {
        let mut cache = MediaReadCache::new();
        cache.set_byte_limits(4, 2);
        let read = |first: bool| {
            cache.user_media_bytes(
                "episode-page",
                (0, 0),
                Duration::from_secs(60),
                std::future::ready(Ok::<_, emby_db::DbError>(())),
                |e| emby_db::DbError::InternalError(e.to_string()),
                move || async move {
                    if first {
                        std::future::pending::<()>().await;
                    }
                    Ok(serde_json::json!(123))
                },
            )
        };
        let mut cx = Context::from_waker(Waker::noop());
        let mut next = std::pin::pin!(read(false));
        {
            let mut first = std::pin::pin!(read(true));
            assert!(first.as_mut().poll(&mut cx).is_pending());
            assert!(next.as_mut().poll(&mut cx).is_pending());
        }
        assert_eq!(next.await?.as_ref(), b"123");
        assert!(
            cache
                .cached_item_detail_response_locally("episode-page")
                .is_none()
        );
        Ok(())
    }

    #[test]
    fn bytes_are_counted_on_replace_evict_and_clear() {
        let mut cache = MediaReadCache::new();
        cache.set_byte_limits(7, 5);
        let put = |key: &str, value: &'static [u8], ttl| {
            cache.cache_item_detail_response_locally_for_user_if_current_scoped(
                key.into(),
                Bytes::from_static(value),
                None,
                Duration::from_secs(ttl),
                (cache.media_read_cache_epoch(), 0),
            )
        };
        put("a", b"one", 40);
        put("a", b"four", 40);
        put("b", b"two", 60);
        assert_eq!(cache.local_item_cache_mut().bytes, 7);
        put("c", b"three", 60);
        assert_eq!(cache.local_item_cache_mut().bytes, 5);
        put("d", b"123456", 1);
        assert_eq!(cache.local_item_cache_mut().bytes, 5);
        cache.clear_local();
        assert_eq!(cache.local_item_cache_mut().bytes, 0);
    }

    #[test]
    fn person_directory_flight_key_separates_sort_keys_and_directions() {
        let fields = emby_db::repo::people::PersonListFields::default();
        let by_name = person_directory_flight_key(1, &[10, 20], false, false, 0, 2_000, fields);
        let by_date = person_directory_flight_key(1, &[10, 20], true, false, 0, 2_000, fields);
        let by_date_desc = person_directory_flight_key(1, &[10, 20], true, true, 0, 2_000, fields);
        assert_ne!(by_name, by_date);
        assert_ne!(by_date, by_date_desc);
    }
}
