use emby_core::concurrency::lock_unpoisoned;
use std::{
    collections::{HashMap, VecDeque},
    sync::Mutex as StdMutex,
    time::{Duration, Instant},
};
const LOGIN_RATE_LIMIT_WINDOW: Duration = Duration::from_secs(15 * 60);
const LOGIN_ACCOUNT_MAX_FAILURES: u32 = 5;
const LOGIN_ACCOUNT_LOCKOUT: Duration = Duration::from_secs(5 * 60);
const LOGIN_IP_MAX_FAILURES: u32 = 20;
const LOGIN_IP_LOCKOUT: Duration = Duration::from_secs(10 * 60);
const LOGIN_RATE_LIMIT_MAX_ENTRIES: usize = 16_384;

#[derive(Debug, Clone)]
struct LoginFailureWindow {
    failures: VecDeque<Instant>,
    locked_until: Option<Instant>,
    last_activity: Instant,
}

impl LoginFailureWindow {
    fn prune_before(&mut self, now: Instant, window: Duration) {
        while let Some(&oldest) = self.failures.front() {
            if now.saturating_duration_since(oldest) >= window {
                self.failures.pop_front();
            } else {
                break;
            }
        }
    }

    fn is_expired(&self, now: Instant, window: Duration) -> bool {
        self.locked_until.is_none_or(|until| until <= now)
            && self
                .failures
                .back()
                .is_none_or(|&ts| now.saturating_duration_since(ts) >= window)
    }

    fn lockout_remaining(&self, now: Instant) -> Option<Duration> {
        self.locked_until
            .filter(|&until| until > now)
            .map(|until| until.saturating_duration_since(now))
    }
}

#[derive(Default)]
struct LoginRateLimitState {
    accounts: HashMap<(std::net::IpAddr, String), LoginFailureWindow>,
    ips: HashMap<std::net::IpAddr, LoginFailureWindow>,
}

/// Bounded in-memory sliding-window brute-force limiter for public-network logins.
#[derive(Default)]
pub struct LoginRateLimiter {
    inner: StdMutex<LoginRateLimitState>,
}

impl LoginRateLimiter {
    pub(crate) fn check(&self, ip: std::net::IpAddr, account_key: &str) -> Result<(), Duration> {
        self.check_at(Instant::now(), ip, account_key)
    }

    pub(crate) fn record_failure(&self, ip: std::net::IpAddr, account_key: &str) {
        self.record_failure_at(Instant::now(), ip, account_key);
    }

    pub(crate) fn record_success(&self, ip: std::net::IpAddr, account_key: &str) {
        let mut state = lock_unpoisoned(&self.inner);
        state.accounts.remove(&(ip, account_key.to_owned()));
    }

    fn check_at(
        &self,
        now: Instant,
        ip: std::net::IpAddr,
        account_key: &str,
    ) -> Result<(), Duration> {
        let state = lock_unpoisoned(&self.inner);
        let ip_wait = state
            .ips
            .get(&ip)
            .and_then(|entry| entry.lockout_remaining(now));
        let account_wait = state
            .accounts
            .get(&(ip, account_key.to_owned()))
            .and_then(|entry| entry.lockout_remaining(now));
        match (ip_wait, account_wait) {
            (Some(a), Some(b)) => Err(a.max(b)),
            (Some(wait), None) | (None, Some(wait)) => Err(wait),
            (None, None) => Ok(()),
        }
    }

    fn record_failure_at(&self, now: Instant, ip: std::net::IpAddr, account_key: &str) {
        let mut state = lock_unpoisoned(&self.inner);
        Self::bump_bucket(
            &mut state.accounts,
            (ip, account_key.to_owned()),
            now,
            LOGIN_ACCOUNT_MAX_FAILURES,
            LOGIN_ACCOUNT_LOCKOUT,
            LOGIN_RATE_LIMIT_MAX_ENTRIES,
        );
        Self::bump_bucket(
            &mut state.ips,
            ip,
            now,
            LOGIN_IP_MAX_FAILURES,
            LOGIN_IP_LOCKOUT,
            LOGIN_RATE_LIMIT_MAX_ENTRIES,
        );
    }

    fn bump_bucket<K: Eq + std::hash::Hash + Clone>(
        map: &mut HashMap<K, LoginFailureWindow>,
        key: K,
        now: Instant,
        max_failures: u32,
        lockout: Duration,
        max_entries: usize,
    ) {
        if !map.contains_key(&key) && map.len() >= max_entries {
            map.retain(|_, entry| !entry.is_expired(now, LOGIN_RATE_LIMIT_WINDOW));
            if map.len() >= max_entries
                && let Some(oldest_key) = map
                    .iter()
                    .min_by_key(|(_, entry)| entry.last_activity)
                    .map(|(k, _)| k.clone())
            {
                map.remove(&oldest_key);
            }
        }
        let entry = map.entry(key).or_insert_with(|| LoginFailureWindow {
            failures: VecDeque::with_capacity(max_failures as usize),
            locked_until: None,
            last_activity: now,
        });
        if entry.locked_until.is_some_and(|until| until <= now) {
            entry.locked_until = None;
        }
        entry.prune_before(now, LOGIN_RATE_LIMIT_WINDOW);
        entry.failures.push_back(now);
        entry.last_activity = now;
        if entry.failures.len() >= max_failures as usize {
            entry.locked_until = Some(now + lockout);
            entry.failures.clear();
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn login_rate_limiter_enforces_account_and_ip_windows_and_clears_on_success()
    -> Result<(), Box<dyn std::error::Error>> {
        use super::{
            LOGIN_ACCOUNT_LOCKOUT, LOGIN_IP_LOCKOUT, LOGIN_IP_MAX_FAILURES, LoginRateLimiter,
        };
        use std::time::{Duration, Instant};

        let limiter = LoginRateLimiter::default();
        let ip: std::net::IpAddr = "203.0.113.42".parse()?;
        let start = Instant::now();

        for _ in 0..4 {
            assert!(limiter.check_at(start, ip, "alice").is_ok());
            limiter.record_failure_at(start, ip, "alice");
        }
        assert!(limiter.check_at(start, ip, "alice").is_ok());
        // 5th failure locks out (ip, alice) for 5 minutes while bob remains allowed.
        limiter.record_failure_at(start, ip, "alice");
        let wait = limiter
            .check_at(start, ip, "alice")
            .err()
            .ok_or("expected lockout")?;
        assert_eq!(wait, LOGIN_ACCOUNT_LOCKOUT);
        assert!(limiter.check_at(start, ip, "bob").is_ok());

        // Lockout expires cleanly after 5 minutes.
        let after_lockout = start + LOGIN_ACCOUNT_LOCKOUT + Duration::from_secs(1);
        assert!(limiter.check_at(after_lockout, ip, "alice").is_ok());

        // Successful login clears account failures immediately.
        for _ in 0..4 {
            limiter.record_failure_at(after_lockout, ip, "alice");
        }
        limiter.record_success(ip, "alice");
        limiter.record_failure_at(after_lockout, ip, "alice");
        assert!(limiter.check_at(after_lockout, ip, "alice").is_ok());

        // 20 failures across distinct accounts lock out the whole IP for 10 minutes.
        let ip_sweep: std::net::IpAddr = "198.51.100.88".parse()?;
        for idx in 0..LOGIN_IP_MAX_FAILURES {
            assert!(
                limiter
                    .check_at(start, ip_sweep, &format!("u{idx}"))
                    .is_ok()
            );
            limiter.record_failure_at(start, ip_sweep, &format!("u{idx}"));
        }
        assert_eq!(
            limiter
                .check_at(start, ip_sweep, "fresh_user")
                .err()
                .ok_or("expected lockout")?,
            LOGIN_IP_LOCKOUT
        );

        // True sliding window: 3 failures at t=0 + 2 failures at t=10m lock out at t=10m;
        // whereas 3 failures at t=0 + 2 failures at t=16m do NOT lock out because the
        // earlier 3 aged out of the 15-minute sliding window.
        let sliding_ip: std::net::IpAddr = "203.0.113.99".parse()?;
        let t0 = Instant::now();
        for _ in 0..3 {
            limiter.record_failure_at(t0, sliding_ip, "carol");
        }
        let t10 = t0 + Duration::from_secs(10 * 60);
        limiter.record_failure_at(t10, sliding_ip, "carol");
        assert!(limiter.check_at(t10, sliding_ip, "carol").is_ok());
        limiter.record_failure_at(t10, sliding_ip, "carol");
        assert_eq!(
            limiter
                .check_at(t10, sliding_ip, "carol")
                .err()
                .ok_or("expected lockout")?,
            LOGIN_ACCOUNT_LOCKOUT
        );

        let sliding_ip2: std::net::IpAddr = "203.0.113.100".parse()?;
        for _ in 0..3 {
            limiter.record_failure_at(t0, sliding_ip2, "dave");
        }
        let t16 = t0 + Duration::from_secs(16 * 60);
        for _ in 0..2 {
            limiter.record_failure_at(t16, sliding_ip2, "dave");
        }
        assert!(
            limiter.check_at(t16, sliding_ip2, "dave").is_ok(),
            "failures older than the 15-minute sliding window must age out"
        );
        Ok(())
    }
}
