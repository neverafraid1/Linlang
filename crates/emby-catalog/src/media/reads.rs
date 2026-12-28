use super::MediaReadCache;
use bytes::Bytes;
use serde_json::Value;
use std::time::Duration;
use uuid::Uuid;

impl MediaReadCache {
    pub fn has_store(&self) -> bool {
        self.store.is_some()
    }
    pub async fn get_or_compute_media_read_json<F, Fut, E>(
        &self,
        cache_key: impl FnOnce() -> String,
        ttl: Duration,
        compute: F,
    ) -> Result<Value, E>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<Value, E>>,
    {
        if !self.has_store() {
            return compute().await;
        }
        self.compute_cached_json(None, &cache_key(), ttl, compute)
            .await
    }

    pub async fn get_or_compute_user_media_read_json<F, Fut, E>(
        &self,
        user_id: Uuid,
        cache_key: &str,
        ttl: Duration,
        compute: F,
    ) -> Result<Value, E>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<Value, E>>,
    {
        if !self.has_store() {
            return compute().await;
        }
        self.compute_cached_json(Some(user_id), cache_key, ttl, compute)
            .await
    }

    async fn compute_cached_json<F, Fut, E>(
        &self,
        user: Option<Uuid>,
        key: &str,
        ttl: Duration,
        compute: F,
    ) -> Result<Value, E>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<Value, E>>,
    {
        let read = || async {
            match user {
                Some(id) => self.cached_user_media_read_json(id, key).await,
                None => self.cached_media_read_json(key).await,
            }
        };
        if let Some(value) = read().await {
            return Ok(value);
        }
        let lock = self.read_lock(match user {
            Some(id) => format!("user:{id}:{key}"),
            None => key.to_owned(),
        });
        let _guard = lock.lock().await;
        if let Some(value) = read().await {
            return Ok(value);
        }
        let epoch = user.map_or_else(
            || (self.media_read_cache_epoch(), 0),
            |id| self.user_media_read_cache_epoch(id),
        );
        let value = compute().await?;
        if let Some(id) = user {
            self.cache_user_media_read_json_if_current(id, key, &value, ttl, epoch)
                .await;
        } else {
            self.cache_media_read_json_if_current(key, &value, ttl, epoch.0)
                .await;
        }
        Ok(value)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn user_media_bytes<F, Fut, E>(
        &self,
        user_id: Uuid,
        item_id: Option<i64>,
        key: &str,
        local_key: &str,
        epoch: (u64, u64),
        ttl: Duration,
        local_limit: usize,
        encode_error: impl FnOnce(serde_json::Error) -> E,
        compute: F,
    ) -> Result<Bytes, E>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<Value, E>>,
    {
        let remember = |bytes: Bytes| {
            if bytes.len() <= local_limit {
                self.cache_item_detail_response_locally_for_user_if_current(
                    local_key.to_owned(),
                    bytes.clone(),
                    ttl,
                    epoch,
                );
            }
            bytes
        };
        let read = || async {
            if let Some(bytes) = self.cached_item_detail_response_locally(local_key) {
                return Some(bytes);
            }
            self.cached_user_media_bytes(user_id, key)
                .await
                .map(remember)
        };
        if let Some(response) = read().await {
            return Ok(response);
        }
        let lock = self.read_lock(local_key.to_owned());
        let _guard = lock.lock().await;
        if let Some(response) = read().await {
            return Ok(response);
        }
        let bytes = Bytes::from(serde_json::to_vec(&compute().await?).map_err(encode_error)?);
        self.cache_user_media_bytes_if_current(user_id, item_id, key, &bytes, ttl, epoch)
            .await;
        Ok(remember(bytes))
    }
}

#[tokio::test]
async fn standalone_reads_never_wait_for_an_unrelated_or_identical_request()
-> Result<(), std::convert::Infallible> {
    let cache = MediaReadCache::new(None);
    let uncached = cache
        .get_or_compute_media_read_json::<_, _, std::convert::Infallible>(
            || panic!("a standalone read must skip key construction"),
            Duration::from_secs(60),
            || async { Ok(serde_json::json!(42)) },
        )
        .await?;
    assert_eq!(uncached, serde_json::json!(42));
    let user = Uuid::new_v4();
    let read = |id| {
        cache.get_or_compute_user_media_read_json(
            id,
            "user-views:false",
            Duration::from_secs(60),
            move || async move { Ok::<_, std::convert::Infallible>(serde_json::json!(id)) },
        )
    };
    let mut busy = std::pin::pin!(
        cache.get_or_compute_user_media_read_json::<_, _, std::convert::Infallible>(
            user,
            "user-views:false",
            Duration::from_secs(60),
            std::future::pending
        )
    );
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(busy.as_mut().poll(&mut cx).is_pending());
    for id in [user, Uuid::new_v4()] {
        let mut next = std::pin::pin!(read(id));
        let ready = next.as_mut().poll(&mut cx);
        assert_eq!(ready, std::task::Poll::Ready(Ok(serde_json::json!(id))));
    }
    Ok(())
}
