use emby_core::concurrency::{lock_unpoisoned, until_cancelled};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex as AsyncMutex, Semaphore, SemaphorePermit, watch};

/// Per-provider request pacing and concurrency, shared across client instances.
pub struct ProviderRateLimiter {
    semaphore: Arc<Semaphore>,
    min_interval: Duration,
    next_slot: AsyncMutex<Instant>,
    cooldown_until: StdMutex<Option<Instant>>,
}

impl ProviderRateLimiter {
    pub fn new(max_concurrent: usize, min_interval: Duration) -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(max_concurrent.max(1))),
            min_interval,
            next_slot: AsyncMutex::new(Instant::now()),
            cooldown_until: StdMutex::new(None),
        }
    }

    /// A shorter response from another in-flight request cannot end a cooldown early.
    pub fn record_rate_limit(&self, delay: Duration) {
        let until = Instant::now() + delay;
        let mut cooldown = lock_unpoisoned(&self.cooldown_until);
        *cooldown = (*cooldown).max(Some(until));
    }

    pub fn cooldown_remaining(&self) -> Option<Duration> {
        let until = (*lock_unpoisoned(&self.cooldown_until))?;
        until.checked_duration_since(Instant::now())
    }

    fn earliest_start(&self, next_slot: Instant) -> Instant {
        let cooldown = *lock_unpoisoned(&self.cooldown_until);
        cooldown.map_or(next_slot, |until| next_slot.max(until))
    }

    /// Cancellation covers the FIFO queue, pacing, cooldown and semaphore wait.
    pub async fn acquire(
        &self,
        cancel_rx: Option<&watch::Receiver<bool>>,
    ) -> Option<SemaphorePermit<'_>> {
        until_cancelled(cancel_rx, self.wait_for_turn())
            .await
            .flatten()
    }

    async fn wait_for_turn(&self) -> Option<SemaphorePermit<'_>> {
        // Only the head of the queue sleeps. Record the actual start after
        // obtaining capacity so queued requests cannot bunch up on release.
        let mut next_slot = self.next_slot.lock().await;
        loop {
            let deadline = self.earliest_start(*next_slot);
            if deadline > Instant::now() {
                tokio::time::sleep_until(deadline.into()).await;
                continue;
            }

            let permit = self.semaphore.acquire().await.ok()?;
            let now = Instant::now();
            if self.earliest_start(*next_slot) <= now {
                *next_slot = now + self.min_interval;
                return Some(permit);
            }
            // A 429 arrived while we were queued for capacity.
            drop(permit);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::pin::{Pin, pin};
    use std::task::{Context, Waker};
    use tokio::time::timeout;

    // Poll once to place the caller at a known wait point before signalling it.
    fn assert_pending(wait: Pin<&mut impl Future>) {
        let mut context = Context::from_waker(Waker::noop());
        assert!(wait.poll(&mut context).is_pending());
    }

    #[tokio::test]
    async fn provider_paces_concurrent_starts() {
        let interval = Duration::from_millis(12);
        let limiter = ProviderRateLimiter::new(3, interval);
        let start = async || {
            let _permit = limiter.acquire(None).await.unwrap();
            Instant::now()
        };
        let (a, b, c) = tokio::join!(start(), start(), start());
        let mut starts = [a, b, c];
        starts.sort();
        for pair in starts.windows(2) {
            assert!(pair[1] - pair[0] >= interval - Duration::from_millis(1));
        }
    }

    #[tokio::test]
    async fn provider_rechecks_shared_cooldown_after_waiting_for_capacity() {
        let limiter = ProviderRateLimiter::new(1, Duration::ZERO);
        let first = limiter.acquire(None).await.unwrap();
        let mut sibling = pin!(limiter.acquire(None));
        assert_pending(sibling.as_mut());

        limiter.record_rate_limit(Duration::from_millis(80));
        drop(first);
        assert_pending(sibling.as_mut());
        assert_eq!(limiter.semaphore.available_permits(), 1);

        let start = Instant::now();
        let extension = Duration::from_millis(120);
        limiter.record_rate_limit(extension);
        limiter.record_rate_limit(Duration::ZERO);
        drop(sibling.await.unwrap());
        assert!(start.elapsed() >= extension);
    }

    async fn cancel_pending_acquire(limiter: &ProviderRateLimiter) {
        let (tx, rx) = watch::channel(false);
        let available = limiter.semaphore.available_permits();
        let mut wait = pin!(limiter.acquire(Some(&rx)));
        assert_pending(wait.as_mut());
        assert_eq!(limiter.semaphore.available_permits(), available);
        tx.send(true).unwrap();
        let result = timeout(Duration::from_millis(100), wait).await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn provider_cancellation_interrupts_pacing_and_cooldown() {
        let delay = Duration::from_secs(30);
        let limiter = ProviderRateLimiter::new(1, delay);
        drop(limiter.acquire(None).await.unwrap());
        cancel_pending_acquire(&limiter).await;
        let limiter = ProviderRateLimiter::new(1, Duration::ZERO);
        limiter.record_rate_limit(delay);
        cancel_pending_acquire(&limiter).await;
        assert_eq!(limiter.semaphore.available_permits(), 1);
    }

    #[tokio::test]
    async fn provider_cancellation_interrupts_semaphore_wait() {
        let limiter = ProviderRateLimiter::new(1, Duration::ZERO);
        let first = limiter.acquire(None).await.unwrap();
        cancel_pending_acquire(&limiter).await;
        drop(first);
        assert_eq!(limiter.semaphore.available_permits(), 1);
    }
}
