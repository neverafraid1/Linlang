use super::{MediaReadCache, flights::Claim};
use bytes::Bytes;
use emby_db::{DbError, DbResult};
use serde_json::Value;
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

impl MediaReadCache {
    /// Only default, viewer-independent detail metadata may reach Redis.
    pub(crate) async fn shared_detail_bytes(
        &self,
        id: i64,
        epoch: u64,
        validate: impl Fn(&[u8]) -> bool,
        load: impl Future<Output = DbResult<Bytes>>,
    ) -> DbResult<(Bytes, bool)> {
        use crate::detail::{ITEM_DETAIL_SHARED_CACHE_TTL as ttl, shared_item_detail_cache_key};
        let key = shared_item_detail_cache_key(id);
        if let Some(bytes) = self.cached_item_detail_response_locally(&key) {
            return Ok((bytes, true));
        }
        let owner = loop {
            match self.details.claim(format!("{epoch}:{id}")) {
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
        let local = self.cached_item_detail_response_locally(&key);
        let remote = if local.is_none() {
            self.readable_detail(id, epoch)
        } else {
            None
        };
        let cached = match &remote {
            Some((store, remote_key)) => store.get_encoded_json(remote_key).await.filter(|value| {
                let valid = validate(value);
                if !valid {
                    tracing::warn!(id, "Discarding mismatched or malformed shared media");
                }
                valid
            }),
            None => local,
        };
        let hit = cached.is_some();
        let bytes = match cached {
            Some(value) => value,
            None => match load.await {
                Ok(bytes) => bytes,
                Err(err) => {
                    owner.publish(Err((&err).into()));
                    return Err(err);
                }
            },
        };
        if self.admits(bytes.len()) {
            self.insert_local_item_detail_cache(
                key,
                super::LocalItemDetailCacheValue::Encoded(bytes.clone()),
                ttl,
                Some(epoch),
                None,
            );
            if !hit && let Some((store, remote_key)) = remote {
                let fill = emby_core::concurrency::lock_unpoisoned(&self.transitions).admit_fill();
                if let Some(_ticket) = fill
                    && self.media_read_cache_epoch() == epoch
                {
                    store.set_encoded(&remote_key, &bytes, ttl).await;
                }
            }
        }
        owner.publish(Ok(bytes.clone()));
        Ok((bytes, hit))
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
        if let Some(bytes) = self.cached_item_detail_response_locally(local_key) {
            validate_hit.await?;
            return Ok(bytes);
        }
        let owner = loop {
            match self
                .details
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
        let bytes = match compute()
            .await
            .and_then(|value| serde_json::to_vec(&value).map_err(encode_error))
        {
            Ok(data) => Bytes::from(data),
            Err(err) => {
                owner.publish(Err((&err).into()));
                return Err(err);
            }
        };
        self.cache_item_detail_response_locally_for_user_if_current(
            local_key.to_owned(),
            bytes.clone(),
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
    use crate::{CatalogCacheError, CatalogCacheStore};
    use emby_core::concurrency::lock_unpoisoned;
    use std::{
        sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
        },
        task::{Context, Waker},
    };
    use tokio::sync::Notify;

    #[tokio::test]
    async fn one_load_for_a_hundred_viewers_even_when_the_payload_is_too_large() -> DbResult<()> {
        let mut cache = MediaReadCache::new(None);
        cache.set_byte_limits(8, 2);
        let loads = AtomicUsize::new(0);
        let release = Notify::new();
        let read = || {
            cache.shared_detail_bytes(1, 0, |_| true, async {
                loads.fetch_add(1, Ordering::Relaxed);
                release.notified().await;
                Ok(Bytes::from_static(b"movie"))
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
            assert_eq!(request.await?.0.as_ref(), b"movie");
        }
        assert!(
            cache
                .cached_item_detail_response_locally("item-detail:shared:1")
                .is_none()
        );
        Ok(())
    }

    #[tokio::test]
    async fn failed_read_releases_followers_and_allows_new_load() -> DbResult<()> {
        let cache = MediaReadCache::new(None);
        let release = Notify::new();
        let mut first = std::pin::pin!(cache.shared_detail_bytes(7, 0, |_| true, async {
            release.notified().await;
            Err(emby_db::DbError::InternalError("failed".into()))
        }));
        let mut other = std::pin::pin!(
            cache.shared_detail_bytes(7, 0, |_| true, async { panic!("duplicate load") })
        );
        let mut cx = Context::from_waker(Waker::noop());
        assert!(first.as_mut().poll(&mut cx).is_pending());
        assert!(other.as_mut().poll(&mut cx).is_pending());
        release.notify_one();
        assert!(first.await.is_err());
        assert!(other.await.is_err());
        let fresh = cache
            .shared_detail_bytes(7, 0, |_| true, async { Ok(Bytes::from_static(b"fresh")) })
            .await?;
        assert_eq!(fresh.0.as_ref(), b"fresh");
        Ok(())
    }

    #[tokio::test]
    async fn dropped_owner_hands_off_the_uncached_response() -> DbResult<()> {
        let mut cache = MediaReadCache::new(None);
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

    #[derive(Default)]
    struct DelayedStore {
        written: Mutex<Vec<String>>,
        release: Notify,
        deleted: Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl CatalogCacheStore for DelayedStore {
        async fn get_encoded_json(&self, _: &str) -> Option<Bytes> {
            None
        }
        async fn set_encoded(&self, key: &str, _: &[u8], _: Duration) {
            self.release.notified().await;
            lock_unpoisoned(&self.written).push(key.into());
        }
        async fn unlink_many(&self, keys: &[String]) -> Result<(), CatalogCacheError> {
            lock_unpoisoned(&self.deleted).extend_from_slice(keys);
            Ok(())
        }
    }

    #[tokio::test]
    async fn probe_waits_for_earlier_shared_writes_and_cancellation_isolates_old_keys()
    -> DbResult<()> {
        let store = Arc::new(DelayedStore::default());
        let cache = MediaReadCache::new(Some(store.clone()));
        let mut cx = Context::from_waker(Waker::noop());
        let mut fill = std::pin::pin!(
            cache.shared_detail_bytes(7, 0, |_| true, async { Ok(Bytes::from_static(b"old")) })
        );
        assert!(fill.as_mut().poll(&mut cx).is_pending());
        {
            let mut cancelled = std::pin::pin!(cache.invalidate_media_versions(&[7]));
            assert!(cancelled.as_mut().poll(&mut cx).is_pending());
        }
        assert_ne!(cache.remote_detail_key(7), "detail:0:7");
        assert_eq!(cache.catalog_media_cache_epoch(), 0);
        let mut purge = std::pin::pin!(cache.invalidate_media_versions(&[7, 8]));
        assert!(purge.as_mut().poll(&mut cx).is_pending());
        assert!(lock_unpoisoned(&store.deleted).is_empty());
        store.release.notify_one();
        fill.await?;
        purge.await;
        assert_eq!(lock_unpoisoned(&store.written).as_slice(), ["detail:0:7"]);
        assert_eq!(
            lock_unpoisoned(&store.deleted).as_slice(),
            ["detail:1:7", "detail:1:8"]
        );
        assert!(
            cache
                .cached_item_detail_response_locally("item-detail:shared:7")
                .is_none()
        );
        Ok(())
    }

    #[tokio::test]
    async fn revocation_does_not_admit_old_keys_before_or_after_cancellation() {
        let cache = MediaReadCache::new(Some(Arc::new(DelayedStore::default())));
        let remote = |epoch| cache.readable_detail(9, epoch).map(|(_, key)| key);
        assert_eq!(remote(0).as_deref(), Some("detail:0:9"));
        let _fill = lock_unpoisoned(&cache.transitions).admit_fill();
        {
            let mut purge = std::pin::pin!(cache.invalidate_media_versions(&[9]));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(purge.as_mut().poll(&mut cx).is_pending());
            assert_eq!(cache.media_read_cache_epoch(), 1);
            assert_eq!(remote(1), None);
        }
        // Cancellation rotated Redis without changing the new local epoch.
        assert_eq!(remote(0), None);
        assert_eq!(remote(1).as_deref(), Some("detail:1:9"));
    }

    #[test]
    fn bytes_are_counted_on_replace_evict_and_clear() {
        let mut cache = MediaReadCache::new(None);
        cache.set_byte_limits(7, 5);
        let put = |key: &str, value: &'static [u8], ttl| {
            cache.cache_item_detail_response_locally(
                key.into(),
                Bytes::from_static(value),
                Duration::from_secs(ttl),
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
}
