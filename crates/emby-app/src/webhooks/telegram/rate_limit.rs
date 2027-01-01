//! Shared pacing for each canonical (API base URL, chat ID) pair.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use emby_core::concurrency::lock_unpoisoned;
use tokio::sync::Notify;
use tokio::time::Instant;

pub const PRIVATE_CHAT_INTERVAL: Duration = Duration::from_millis(1100);
pub const GROUP_CHAT_INTERVAL: Duration = Duration::from_millis(3000);
pub const MAX_TRACKED_CHATS: usize = 512;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThrottleDecision {
    Ready,
    InFlight,
    WaitUntil(Instant),
}

#[derive(Debug)]
struct ChatGate {
    next_allowed_at: Instant,
    // A Telegram retry_after in u64 seconds can exceed the platform's Instant range.
    cooldown_429: Option<(Instant, Duration)>,
}

impl ChatGate {
    fn remaining_429(&self, now: Instant) -> Duration {
        let Some((start, delay)) = self.cooldown_429 else {
            return Duration::ZERO;
        };
        match now.checked_duration_since(start) {
            Some(elapsed) => delay.saturating_sub(elapsed),
            None => delay.saturating_add(start - now),
        }
    }

    fn remaining(&self, now: Instant) -> Duration {
        self.next_allowed_at
            .saturating_duration_since(now)
            .max(self.remaining_429(now))
    }
}

#[derive(Debug, Default)]
pub struct ChatThrottle {
    gates: HashMap<(String, String), ChatGate>,
    in_flight: HashSet<(String, String)>,
}

impl ChatThrottle {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn check_ready(&self, key: &(String, String), now: Instant) -> Option<Instant> {
        let mut recheck_in = self.gates.get(key)?.remaining(now);
        if recheck_in.is_zero() {
            return None;
        }
        // If the deadline exceeds the clock range, only the next recheck moves
        // earlier. The stored cooldown still covers the entire retry_after.
        loop {
            if let Some(until) = now.checked_add(recheck_in) {
                return Some(until);
            }
            recheck_in /= 2;
        }
    }

    pub fn decide(&self, key: &(String, String), now: Instant) -> ThrottleDecision {
        if self.is_in_flight(key) {
            return ThrottleDecision::InFlight;
        }
        self.check_ready(key, now)
            .map_or(ThrottleDecision::Ready, ThrottleDecision::WaitUntil)
    }

    pub fn try_reserve(
        &mut self,
        key: (String, String),
        now: Instant,
    ) -> Result<(), Option<Instant>> {
        match self.decide(&key, now) {
            ThrottleDecision::InFlight => Err(None),
            ThrottleDecision::WaitUntil(until) => Err(Some(until)),
            ThrottleDecision::Ready => {
                self.in_flight.insert(key);
                Ok(())
            }
        }
    }

    pub fn release(&mut self, key: &(String, String)) {
        self.in_flight.remove(key);
    }

    pub fn is_in_flight(&self, key: &(String, String)) -> bool {
        self.in_flight.contains(key)
    }

    /// Synchronous tests only need to observe explicit Telegram cooldowns.
    pub fn is_rate_limited(&self, key: &(String, String), now: Instant) -> Option<Duration> {
        let remaining = self.gates.get(key)?.remaining_429(now);
        (!remaining.is_zero()).then_some(remaining)
    }

    pub fn record_send(&mut self, key: (String, String), is_group: bool, now: Instant) {
        let interval = if is_group {
            GROUP_CHAT_INTERVAL
        } else {
            PRIVATE_CHAT_INTERVAL
        };
        let gate = self.gate(key, now);
        gate.next_allowed_at = gate.next_allowed_at.max(now + interval);
    }

    pub fn record_retry_after(
        &mut self,
        key: (String, String),
        retry_after: Duration,
        now: Instant,
    ) {
        if retry_after.is_zero() {
            return;
        }
        let gate = self.gate(key, now);
        if retry_after > gate.remaining_429(now) {
            gate.cooldown_429 = Some((now, retry_after));
            if let Some(until) = now.checked_add(retry_after) {
                gate.next_allowed_at = gate.next_allowed_at.max(until);
            }
        }
    }

    fn gate(&mut self, key: (String, String), now: Instant) -> &mut ChatGate {
        if self.len() >= MAX_TRACKED_CHATS {
            self.gates.retain(|_, gate| !gate.remaining(now).is_zero());
            if self.len() >= MAX_TRACKED_CHATS && !self.gates.contains_key(&key) {
                self.evict_one(now);
            }
        }
        self.gates.entry(key).or_insert(ChatGate {
            next_allowed_at: now,
            cooldown_429: None,
        })
    }

    fn evict_one(&mut self, now: Instant) {
        let victim = self
            .gates
            .iter()
            .min_by_key(|(key, gate)| {
                let limited = !gate.remaining_429(now).is_zero();
                (limited, gate.remaining(now), *key)
            })
            .map(|(key, _)| key.clone());
        if let Some(key) = victim {
            self.gates.remove(&key);
        }
    }

    pub fn clear(&mut self) {
        self.gates.clear();
        self.in_flight.clear();
    }

    pub fn len(&self) -> usize {
        self.gates.len()
    }

    pub fn is_empty(&self) -> bool {
        self.gates.is_empty() && self.in_flight.is_empty()
    }
}

/// Holds a chat slot through worker completion without holding the mutex during I/O.
pub struct ChatReservationGuard {
    throttle: Arc<Mutex<ChatThrottle>>,
    key: (String, String),
    released: Option<Arc<Notify>>,
}

pub fn reserve_chat(
    throttle: &Arc<Mutex<ChatThrottle>>,
    key: (String, String),
    now: Instant,
) -> Result<ChatReservationGuard, Option<Instant>> {
    lock_unpoisoned(throttle).try_reserve(key.clone(), now)?;
    Ok(ChatReservationGuard {
        throttle: Arc::clone(throttle),
        key,
        released: None,
    })
}

/// Reserve a chat slot for a synchronous test send, rejecting active 429 cooldowns
/// or concurrent in-flight deliveries targeting the same chat without blocking.
/// Dropping the guard releases the slot and notifies the dispatcher so endpoints
/// parked in `WaitingForChat` resume immediately.
pub fn reserve_chat_for_test(
    throttle: &Arc<Mutex<ChatThrottle>>,
    key: (String, String),
    now: Instant,
    released: Option<Arc<Notify>>,
) -> Result<ChatReservationGuard, Option<Duration>> {
    let mut guard = lock_unpoisoned(throttle);
    if let Some(remaining) = guard.is_rate_limited(&key, now) {
        return Err(Some(remaining));
    }
    if guard.is_in_flight(&key) {
        return Err(None);
    }
    guard.in_flight.insert(key.clone());
    Ok(ChatReservationGuard {
        throttle: Arc::clone(throttle),
        key,
        released,
    })
}

impl ChatReservationGuard {
    pub fn chat_key(&self) -> &(String, String) {
        &self.key
    }
}

impl Drop for ChatReservationGuard {
    fn drop(&mut self) {
        lock_unpoisoned(&self.throttle).release(&self.key);
        if let Some(notify) = &self.released {
            notify.notify_one();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::advance;

    fn chat(id: &str) -> (String, String) {
        ("https://api.telegram.org".into(), id.into())
    }

    #[test]
    fn reservation_distinguishes_in_flight_from_pacing() {
        let mut throttle = ChatThrottle::new();
        let key = chat("123");
        let now = Instant::now();
        assert_eq!(throttle.try_reserve(key.clone(), now), Ok(()));
        assert!(!throttle.is_empty());
        throttle.record_send(key.clone(), false, now);
        assert_eq!(throttle.decide(&key, now), ThrottleDecision::InFlight);
        assert_eq!(throttle.try_reserve(key.clone(), now), Err(None));
        throttle.release(&key);
        assert_eq!(
            throttle.try_reserve(key.clone(), now),
            Err(Some(now + PRIVATE_CHAT_INTERVAL))
        );
        assert_eq!(
            throttle.try_reserve(key, now + PRIVATE_CHAT_INTERVAL),
            Ok(())
        );
        throttle.clear();
        assert!(throttle.is_empty());
    }

    #[test]
    fn chat_guard_releases_on_drop_and_unwind() {
        let throttle = Arc::new(Mutex::new(ChatThrottle::new()));
        let key = chat("123");
        let now = Instant::now();
        let Ok(guard) = reserve_chat(&throttle, key.clone(), now) else {
            panic!("chat should be available");
        };
        assert_eq!(guard.chat_key(), &key);
        assert!(matches!(
            reserve_chat(&throttle, key.clone(), now),
            Err(None)
        ));
        drop(guard);
        assert!(!lock_unpoisoned(&throttle).is_in_flight(&key));
        let result = std::panic::catch_unwind(|| {
            let Ok(_guard) = reserve_chat(&throttle, key.clone(), now) else {
                return;
            };
            panic!("worker failed");
        });
        assert!(result.is_err());
        assert!(lock_unpoisoned(&throttle).is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn abort_before_first_poll_releases_chat_reservation() {
        let throttle = Arc::new(Mutex::new(ChatThrottle::new()));
        let key = chat("123");
        let Ok(guard) = reserve_chat(&throttle, key.clone(), Instant::now()) else {
            panic!("chat should be available");
        };
        let worker = tokio::spawn(async move {
            let _reservation = guard;
            std::future::pending::<()>().await;
        });
        assert!(lock_unpoisoned(&throttle).is_in_flight(&key));
        worker.abort();
        assert!(matches!(worker.await, Err(error) if error.is_cancelled()));
        assert!(lock_unpoisoned(&throttle).is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn private_chat_paces_1100ms_group_paces_3000ms_and_429_enforces_exact_retry_after() {
        let mut throttle = ChatThrottle::new();
        let now = Instant::now();
        let private = chat("123456");
        assert_eq!(throttle.decide(&private, now), ThrottleDecision::Ready);
        throttle.record_send(private.clone(), false, now);
        assert_eq!(
            throttle.decide(&private, now),
            ThrottleDecision::WaitUntil(now + Duration::from_millis(1100))
        );
        for key in [chat("-100123"), chat("@channel")] {
            throttle.record_send(key.clone(), true, now);
            assert_eq!(
                throttle.check_ready(&key, now),
                Some(now + Duration::from_secs(3))
            );
        }
        advance(PRIVATE_CHAT_INTERVAL).await;
        assert_eq!(throttle.check_ready(&private, Instant::now()), None);
        let start = Instant::now();
        let delay = Duration::from_secs(240);
        throttle.record_retry_after(private.clone(), delay, start);
        assert_eq!(throttle.check_ready(&private, start), Some(start + delay));
        advance(delay - Duration::from_millis(1)).await;
        assert_eq!(
            throttle.is_rate_limited(&private, Instant::now()),
            Some(Duration::from_millis(1))
        );
        advance(Duration::from_millis(1)).await;
        assert_eq!(
            throttle.decide(&private, Instant::now()),
            ThrottleDecision::Ready
        );
        assert_eq!(throttle.is_rate_limited(&private, Instant::now()), None);
    }

    #[tokio::test(start_paused = true)]
    async fn record_send_never_shortens_active_429_cooldown_and_is_rate_limited_distinguishes_429()
    {
        let mut throttle = ChatThrottle::new();
        let key = chat("-100123");
        let now = Instant::now();
        throttle.record_send(key.clone(), true, now);
        assert_eq!(throttle.is_rate_limited(&key, now), None);
        throttle.record_retry_after(key.clone(), Duration::from_secs(10), now);
        advance(Duration::from_secs(1)).await;
        throttle.record_send(key.clone(), true, Instant::now());
        throttle.record_retry_after(key.clone(), Duration::from_secs(2), Instant::now());
        assert_eq!(
            throttle.is_rate_limited(&key, Instant::now()),
            Some(Duration::from_secs(9))
        );
        assert_eq!(
            throttle.check_ready(&key, Instant::now()),
            Some(now + Duration::from_secs(10))
        );
        advance(Duration::from_secs(8)).await;
        throttle.record_send(key.clone(), true, Instant::now());
        advance(Duration::from_secs(1)).await;
        assert_eq!(throttle.is_rate_limited(&key, Instant::now()), None);
        assert_eq!(
            throttle.check_ready(&key, Instant::now()),
            Some(now + Duration::from_secs(12))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn short_retry_after_preserves_group_pacing_and_is_scoped_to_the_api_base() {
        let mut throttle = ChatThrottle::new();
        let key = chat("@channel");
        let other = ("https://tg.example.com".into(), key.1.clone());
        let now = Instant::now();
        throttle.record_send(key.clone(), true, now);
        throttle.record_retry_after(key.clone(), Duration::from_secs(1), now);
        assert_eq!(throttle.check_ready(&other, now), None);
        assert_eq!(throttle.is_rate_limited(&other, now), None);
        advance(Duration::from_secs(1)).await;
        assert_eq!(throttle.is_rate_limited(&key, Instant::now()), None);
        assert_eq!(
            throttle.check_ready(&key, Instant::now()),
            Some(now + GROUP_CHAT_INTERVAL)
        );
        advance(Duration::from_secs(2)).await;
        assert_eq!(throttle.check_ready(&key, Instant::now()), None);
    }

    #[tokio::test(start_paused = true)]
    async fn retry_after_beyond_clock_range_preserves_the_entire_cooldown() {
        let mut throttle = ChatThrottle::new();
        let key = chat("42");
        let retry = Duration::from_secs(u64::MAX);
        throttle.record_retry_after(key.clone(), retry, Instant::now());
        advance(Duration::from_secs(1)).await;
        let now = Instant::now();
        throttle.record_send(key.clone(), false, now);
        throttle.record_retry_after(key.clone(), Duration::from_secs(1), now);
        assert_eq!(
            throttle.is_rate_limited(&key, now),
            Some(retry - Duration::from_secs(1))
        );
        assert!(throttle.check_ready(&key, now).is_some_and(|at| at > now));
    }

    #[tokio::test(start_paused = true)]
    async fn chat_throttle_prunes_expired_entries_and_stays_bounded_at_512() {
        let mut throttle = ChatThrottle::new();
        let now = Instant::now();
        let limited = chat("1");
        throttle.record_retry_after(limited.clone(), Duration::from_secs(1), now);
        for id in 2..=512 {
            throttle.record_send(chat(&id.to_string()), false, now);
        }
        assert_eq!(throttle.len(), 512);
        throttle.record_send(chat("513"), false, now);
        assert_eq!(throttle.len(), 512);
        assert_eq!(
            throttle.is_rate_limited(&limited, now),
            Some(Duration::from_secs(1))
        );
        throttle.record_send(limited.clone(), true, now);
        assert_eq!(throttle.len(), 512);
        advance(PRIVATE_CHAT_INTERVAL).await;
        throttle.record_send(chat("514"), false, Instant::now());
        assert_eq!(throttle.len(), 2);
        assert_eq!(
            throttle.check_ready(&limited, Instant::now()),
            Some(now + GROUP_CHAT_INTERVAL)
        );
        throttle.clear();
        assert!(throttle.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn full_cooldown_map_evicts_earliest_deadline_for_new_chat() {
        let mut throttle = ChatThrottle::new();
        let now = Instant::now();
        for id in 1..=513 {
            throttle.record_retry_after(chat(&id.to_string()), Duration::from_secs(id), now);
        }
        assert_eq!(throttle.len(), MAX_TRACKED_CHATS);
        assert_eq!(throttle.check_ready(&chat("1"), now), None);
        advance(Duration::from_secs(1)).await;
        assert_eq!(
            throttle.is_rate_limited(&chat("2"), Instant::now()),
            Some(Duration::from_secs(1))
        );
    }
}
