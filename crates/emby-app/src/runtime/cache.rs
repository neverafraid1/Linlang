//! Optional Redis transport for shared catalog metadata.
//!
//! Cache availability must never affect authentication or playback. Callers
//! receive a cache miss when Redis is unavailable and use PostgreSQL instead.

use emby_catalog::{CatalogCacheError, CatalogCacheStore};
use redis::{AsyncCommands, aio::ConnectionManager};
use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::time::timeout;
use tracing::debug;

const REDIS_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const REDIS_OPERATION_TIMEOUT: Duration = Duration::from_millis(100);
const REDIS_RETRY_DELAY: Duration = Duration::from_secs(1);

/// Best-effort cache unavailability error (Redis timed out, failed, or circuit-open).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("shared cache unavailable")]
pub struct RedisCacheError;

#[derive(Clone)]
pub struct RedisCache {
    connection: ConnectionManager,
    key_prefix: Arc<str>,
    health_epoch: Instant,
    /// Milliseconds since `health_epoch` until which Redis operations are
    /// short-circuited (`0` means healthy, avoiding locks on the hot path).
    retry_after_ms: Arc<AtomicU64>,
}

impl RedisCache {
    pub async fn connect(url: &str, key_prefix: &str) -> Result<Self, redis::RedisError> {
        let client = redis::Client::open(url)?;
        let connection = timeout(REDIS_CONNECT_TIMEOUT, ConnectionManager::new(client))
            .await
            .map_err(|_| redis_timeout_error("Redis connection timed out"))??;
        let mut healthcheck = connection.clone();
        timeout(
            REDIS_CONNECT_TIMEOUT,
            redis::cmd("PING").query_async::<String>(&mut healthcheck),
        )
        .await
        .map_err(|_| redis_timeout_error("Redis health check timed out"))??;
        Ok(Self {
            connection,
            // Local catalog generations restart at zero. Give each process its
            // own namespace so expired sessions and previous catalog generations
            // are unreachable even if Redis survives an application restart.
            key_prefix: Arc::from(format!(
                "{}:catalog:{}",
                key_prefix.trim_end_matches(':'),
                uuid::Uuid::new_v4().simple()
            )),
            health_epoch: Instant::now(),
            retry_after_ms: Arc::new(AtomicU64::new(0)),
        })
    }

    pub(crate) async fn ping(&self) -> Result<(), RedisCacheError> {
        let mut connection = self.connection.clone();
        let reply: String = self
            .execute("ping", redis::cmd("PING").query_async(&mut connection))
            .await?;
        if reply == "PONG" {
            Ok(())
        } else {
            Err(RedisCacheError)
        }
    }

    fn key(&self, key: &str) -> String {
        format!("{}:{key}", self.key_prefix)
    }

    async fn execute<T, F>(&self, action: &'static str, operation: F) -> Result<T, RedisCacheError>
    where
        F: Future<Output = redis::RedisResult<T>>,
    {
        if !self.begin_operation() {
            return Err(RedisCacheError);
        }
        match timeout(REDIS_OPERATION_TIMEOUT, operation).await {
            Ok(Ok(value)) => {
                self.finish_operation(true);
                Ok(value)
            }
            Ok(Err(error)) => {
                self.finish_operation(false);
                debug!(%error, action, "Redis cache operation failed; falling back to source of truth");
                Err(RedisCacheError)
            }
            Err(_) => {
                self.finish_operation(false);
                debug!(
                    action,
                    "Redis cache operation timed out; falling back to source of truth"
                );
                Err(RedisCacheError)
            }
        }
    }

    fn begin_operation(&self) -> bool {
        let retry_after = self.retry_after_ms.load(Ordering::Relaxed);
        if retry_after == 0 {
            return true;
        }
        let elapsed_ms = u64::try_from(self.health_epoch.elapsed().as_millis()).unwrap_or(u64::MAX);
        elapsed_ms >= retry_after
    }

    fn finish_operation(&self, success: bool) {
        if success {
            if self.retry_after_ms.load(Ordering::Relaxed) != 0 {
                self.retry_after_ms.store(0, Ordering::Relaxed);
            }
        } else {
            let now_ms = u64::try_from(self.health_epoch.elapsed().as_millis()).unwrap_or(u64::MAX);
            let delay_ms = u64::try_from(REDIS_RETRY_DELAY.as_millis()).unwrap_or(1000);
            let until = now_ms.saturating_add(delay_ms).max(1);
            self.retry_after_ms.store(until, Ordering::Relaxed);
        }
    }
}

fn redis_timeout_error(message: &'static str) -> redis::RedisError {
    redis::RedisError::from((redis::ErrorKind::Io, message))
}

#[async_trait::async_trait]
impl CatalogCacheStore for RedisCache {
    async fn get_encoded_json(&self, key: &str) -> Option<bytes::Bytes> {
        let mut connection = self.connection.clone();
        let bytes = self
            .execute("read", connection.get::<_, Option<Vec<u8>>>(self.key(key)))
            .await
            .ok()??;
        if let Err(error) = serde_json::from_slice::<serde::de::IgnoredAny>(&bytes) {
            debug!(%error, "Malformed Redis metadata, reloading from PostgreSQL");
            return None;
        }
        Some(bytes.into())
    }

    async fn set_encoded(&self, key: &str, bytes: &[u8], ttl: Duration) {
        if ttl.is_zero() {
            return;
        }
        let mut connection = self.connection.clone();
        let mut command = redis::cmd("SET");
        command
            .arg(self.key(key))
            .arg(bytes)
            .arg("PX")
            .arg(u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX).max(1));
        let _ = self
            .execute("write", command.query_async::<()>(&mut connection))
            .await;
    }

    async fn unlink_many(&self, keys: &[String]) -> Result<(), CatalogCacheError> {
        if keys.is_empty() {
            return Ok(());
        }
        let mut connection = self.connection.clone();
        let mut command = redis::cmd("UNLINK");
        for key in keys {
            command.arg(self.key(key));
        }
        self.execute("unlink", command.query_async::<i64>(&mut connection))
            .await
            .map(|_| ())
            .map_err(|error| CatalogCacheError(Box::new(error)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    async fn connect(prefix: &str) -> RedisCache {
        RedisCache::connect(&std::env::var("REDIS_TEST_URL").unwrap(), prefix)
            .await
            .unwrap()
    }

    const TTL: Duration = Duration::from_secs(60);
    const KEY: &str = "item-detail:shared:42";
    const PAYLOAD: &[u8] = br#"{"Id":"42"}"#;

    #[tokio::test]
    #[ignore = "requires REDIS_TEST_URL"]
    async fn shared_cache_isolates_restarts_and_old_session_keys() {
        let prefix = format!("linlang:cache-test:{}", Uuid::new_v4().simple());
        let old = connect(&prefix).await;
        let mut connection = old.connection.clone();
        let legacy = format!("{prefix}:session:obsolete");
        redis::cmd("SETEX")
            .arg(&legacy)
            .arg(60)
            .arg(PAYLOAD)
            .query_async::<()>(&mut connection)
            .await
            .unwrap();
        old.set_encoded(KEY, PAYLOAD, TTL).await;
        let restarted = connect(&prefix).await;
        assert!(
            restarted
                .get_encoded_json("session:obsolete")
                .await
                .is_none()
        );
        assert!(restarted.get_encoded_json(KEY).await.is_none());
        restarted.set_encoded(KEY, b"{}", TTL).await;
        old.unlink_many(&[KEY.into()]).await.unwrap();
        assert_eq!(
            restarted.get_encoded_json(KEY).await.as_deref(),
            Some(b"{}".as_slice())
        );
        restarted.unlink_many(&[KEY.into()]).await.unwrap();
        redis::cmd("UNLINK")
            .arg(legacy)
            .query_async::<i64>(&mut connection)
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires REDIS_TEST_URL"]
    async fn shared_cache_sets_payload_ttl_and_rejects_invalid_json() {
        let cache = connect("linlang:test").await;
        cache.set_encoded(KEY, b"not-json", TTL).await;
        let mut connection = cache.connection.clone();
        let ttl = redis::cmd("PTTL")
            .arg(cache.key(KEY))
            .query_async::<i64>(&mut connection)
            .await
            .unwrap();
        assert!((1..=60_000).contains(&ttl));
        assert!(cache.get_encoded_json(KEY).await.is_none());
        cache.set_encoded(KEY, PAYLOAD, TTL).await;
        assert_eq!(cache.get_encoded_json(KEY).await.as_deref(), Some(PAYLOAD));
        cache.unlink_many(&[KEY.into()]).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires REDIS_TEST_URL"]
    async fn shared_cache_unlinks_only_requested_versions() {
        let cache = connect("linlang:test").await;
        let keys = [KEY, "item-detail:shared:43", "item-detail:shared:44"].map(String::from);
        for key in &keys {
            cache.set_encoded(key, PAYLOAD, TTL).await;
            assert_eq!(cache.get_encoded_json(key).await.as_deref(), Some(PAYLOAD));
        }
        cache.unlink_many(&[]).await.unwrap();
        cache.unlink_many(&keys[..2]).await.unwrap();
        for key in &keys[..2] {
            assert!(cache.get_encoded_json(key).await.is_none());
        }
        assert_eq!(
            cache.get_encoded_json(&keys[2]).await.as_deref(),
            Some(PAYLOAD)
        );
        cache.unlink_many(&keys).await.unwrap();
    }
}
