use dashmap::DashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex as AsyncMutex, watch};
use tokio::time::Instant;
use uuid::Uuid;

use super::client::{ScrobbleClientError, is_cancelled, sleep_cancellable};
use super::provider::ScrobbleProvider;

#[derive(Debug, Clone)]
struct RateLimitSlot {
    next_write_at: Instant,
    cooldown_until: Instant,
}

impl Default for RateLimitSlot {
    fn default() -> Self {
        let now = Instant::now();
        Self {
            next_write_at: now,
            cooldown_until: now,
        }
    }
}

/// Per-account atomic rate limiter shared across real-time scrobbling, manual
/// sync, scheduled tasks, and retries.
///
/// Guarantees:
/// - Concurrent writes atomically reserve non-overlapping slots (`min_spacing`).
/// - Server `Retry-After` deadlines are NEVER truncated; if a wait exceeds the
///   caller's `max_wait` budget, the full deadline remains intact and the
///   caller fails fast instead of hitting upstream early.
pub struct KeyedRateLimiter {
    slots: DashMap<String, Arc<AsyncMutex<RateLimitSlot>>>,
    write_spacing: Duration,
    device_code_gate: DashMap<ScrobbleProvider, Instant>,
    device_code_spacing: Duration,
}

const IDLE_RECLAIM_THRESHOLD: usize = 64;

impl KeyedRateLimiter {
    pub fn new(write_spacing: Duration, device_code_spacing: Duration) -> Self {
        Self {
            slots: DashMap::new(),
            write_spacing,
            device_code_gate: DashMap::new(),
            device_code_spacing,
        }
    }

    fn slot(&self, key: &str) -> Arc<AsyncMutex<RateLimitSlot>> {
        if let Some(existing) = self.slots.get(key) {
            return Arc::clone(&*existing);
        }
        if self.slots.len() >= IDLE_RECLAIM_THRESHOLD {
            self.reclaim_idle();
        }
        Arc::clone(
            &*self
                .slots
                .entry(key.to_string())
                .or_insert_with(|| Arc::new(AsyncMutex::new(RateLimitSlot::default()))),
        )
    }

    pub async fn active_cooldown_remaining(&self, key: &str) -> Option<Duration> {
        let existing = self.slots.get(key).map(|entry| Arc::clone(&*entry))?;
        let slot = existing.lock().await;
        let now = Instant::now();
        (slot.cooldown_until > now).then(|| slot.cooldown_until.saturating_duration_since(now))
    }

    /// Computes the rate-limit bucket key for an account. Trakt enforces rate
    /// limits per authenticated remote user, while DuckLog enforces per token.
    pub fn rate_key(
        provider: ScrobbleProvider,
        user_id: Uuid,
        remote_username: Option<&str>,
    ) -> String {
        match provider {
            ScrobbleProvider::Trakt => {
                match remote_username.map(str::trim).filter(|s| !s.is_empty()) {
                    Some(name) => format!("trakt:user:{}", name.to_ascii_lowercase()),
                    None => format!("trakt:local:{user_id}"),
                }
            }
            ScrobbleProvider::DuckLog => format!("ducklog:local:{user_id}"),
        }
    }

    /// Atomically attempts to reserve a write slot right NOW (called ONLY while
    /// holding an HTTP concurrency permit so semaphore queueing can never burst
    /// multiple writes for the same account simultaneously).
    ///
    /// Returns:
    /// - `Ok(None)`: write slot reserved immediately; caller may send now.
    /// - `Ok(Some(wait))`: caller MUST drop its HTTP permit, sleep `wait`, and retry.
    /// - `Err(RateLimited)`: required wait exceeds `deadline_budget`; full
    ///   cooldown remains intact on the limiter.
    pub async fn try_reserve_write_now(
        &self,
        key: &str,
        deadline_budget: Instant,
    ) -> Result<Option<Duration>, ScrobbleClientError> {
        let slot_mutex = self.slot(key);
        let mut slot = slot_mutex.lock().await;
        let now = Instant::now();
        let earliest = slot.next_write_at.max(slot.cooldown_until);
        if earliest > deadline_budget {
            return Err(ScrobbleClientError::RateLimited {
                retry_after: earliest.saturating_duration_since(now),
            });
        }
        if earliest > now {
            return Ok(Some(earliest.saturating_duration_since(now)));
        }
        slot.next_write_at = now + self.write_spacing;
        Ok(None)
    }

    /// Checks whether a read (`GET`) may proceed immediately under the current
    /// `429 Retry-After` cooldown.
    pub async fn check_read_cooldown_now(
        &self,
        key: &str,
        deadline_budget: Instant,
    ) -> Result<Option<Duration>, ScrobbleClientError> {
        let slot_mutex = self.slot(key);
        let slot = slot_mutex.lock().await;
        let now = Instant::now();
        if slot.cooldown_until > deadline_budget {
            return Err(ScrobbleClientError::RateLimited {
                retry_after: slot.cooldown_until.saturating_duration_since(now),
            });
        }
        if slot.cooldown_until > now {
            return Ok(Some(slot.cooldown_until.saturating_duration_since(now)));
        }
        Ok(None)
    }

    /// Waits for any active `429 Retry-After` cooldown before issuing a `GET`.
    pub async fn acquire_read(
        &self,
        key: &str,
        max_wait: Duration,
        mut cancel_rx: Option<&mut watch::Receiver<bool>>,
    ) -> Result<(), ScrobbleClientError> {
        let deadline_budget = Instant::now() + max_wait;
        loop {
            if is_cancelled(cancel_rx.as_deref()) {
                return Err(ScrobbleClientError::Cancelled);
            }
            match self.check_read_cooldown_now(key, deadline_budget).await? {
                None => return Ok(()),
                Some(wait) => sleep_cancellable(wait, cancel_rx.as_deref_mut()).await?,
            }
        }
    }

    /// Records an upstream `429 Retry-After` cooldown without clamping or
    /// truncating the duration requested by the server.
    pub async fn record_retry_after(&self, key: &str, retry_after: Duration) {
        let retry_after = retry_after.max(Duration::from_secs(1));
        let slot_mutex = self.slot(key);
        let mut slot = slot_mutex.lock().await;
        let until = Instant::now() + retry_after;
        if until > slot.cooldown_until {
            slot.cooldown_until = until;
        }
        if until > slot.next_write_at {
            slot.next_write_at = until;
        }
    }

    // Only advance the provider clock at dispatch, with an HTTP permit in hand.
    // A waiting or dropped caller cannot reserve a future slot.
    pub(super) fn try_device_code(
        &self,
        provider: ScrobbleProvider,
        deadline: Instant,
    ) -> Result<Option<Duration>, ScrobbleClientError> {
        let mut next = self
            .device_code_gate
            .entry(provider)
            .or_insert_with(Instant::now);
        let now = Instant::now();
        if *next > now {
            let retry_after = *next - now;
            if *next > deadline {
                return Err(ScrobbleClientError::RateLimited { retry_after });
            }
            return Ok(Some(retry_after));
        }
        *next = now + self.device_code_spacing;
        Ok(None)
    }

    pub(super) fn record_device_code_retry_after(
        &self,
        provider: ScrobbleProvider,
        retry_after: Duration,
    ) {
        let until = Instant::now() + retry_after.max(Duration::from_secs(1));
        self.device_code_gate
            .entry(provider)
            .and_modify(|next| *next = (*next).max(until))
            .or_insert(until);
    }

    // DashMap excludes new references during retain. Outstanding waiters and
    // shared remote username cooldowns must outlive a local user's disconnect.
    pub(super) fn reclaim_idle(&self) {
        let now = Instant::now();
        self.slots.retain(|_, slot| {
            Arc::strong_count(slot) > 1
                || slot
                    .try_lock()
                    .map_or(true, |s| s.next_write_at > now || s.cooldown_until > now)
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn device_waiters_cannot_push_the_provider_clock_forward()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let interval = Duration::from_secs(5);
        let limiter = KeyedRateLimiter::new(interval, interval);
        let now = Instant::now();
        let trakt = ScrobbleProvider::Trakt;
        assert_eq!(limiter.try_device_code(trakt, now)?, None);
        for _ in 0..100 {
            assert_eq!(
                limiter.try_device_code(trakt, now + interval)?,
                Some(interval)
            );
        }
        assert_eq!(
            limiter.try_device_code(ScrobbleProvider::DuckLog, now)?,
            None
        );
        tokio::time::advance(interval).await;
        assert_eq!(limiter.try_device_code(trakt, now + interval)?, None);
        limiter.record_device_code_retry_after(trakt, interval * 10);
        assert!(matches!(
            limiter.try_device_code(trakt, now + interval * 2),
            Err(ScrobbleClientError::RateLimited { .. })
        ));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn reclaim_respects_owners_and_remote_cooldown() {
        let limiter = KeyedRateLimiter::new(Duration::ZERO, Duration::ZERO);
        let owner = limiter.slot("active");
        limiter
            .record_retry_after("trakt:user:shared", Duration::from_secs(10))
            .await;
        limiter.reclaim_idle();
        assert_eq!(limiter.slots.len(), 2);
        drop(owner);
        tokio::time::advance(Duration::from_secs(10)).await;
        limiter.reclaim_idle();
        assert!(limiter.slots.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn on_demand_reclaim_clears_expired_slots_when_inserting_at_threshold() {
        let limiter = KeyedRateLimiter::new(Duration::from_secs(1), Duration::ZERO);
        for idx in 0..IDLE_RECLAIM_THRESHOLD {
            let key = format!("trakt:local:{idx}");
            let _ = limiter
                .try_reserve_write_now(&key, Instant::now() + Duration::from_secs(5))
                .await
                .unwrap();
        }
        assert_eq!(limiter.slots.len(), IDLE_RECLAIM_THRESHOLD);
        tokio::time::advance(Duration::from_secs(2)).await;

        // Inserting a new key once len >= 64 triggers on-demand reclaim_idle().
        let _ = limiter.slot("trakt:local:fresh");
        assert_eq!(limiter.slots.len(), 1);
        assert!(limiter.slots.contains_key("trakt:local:fresh"));
    }
}
