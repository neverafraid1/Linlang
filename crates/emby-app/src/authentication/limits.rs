use emby_core::concurrency::lock_unpoisoned;
use std::{
    collections::{HashMap, VecDeque},
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    sync::{Arc, Mutex as StdMutex},
    time::{Duration, Instant},
};

/// Shared fallback bucket key for non-LAN callers whose client IP could not be
/// resolved (for example a malformed `X-Forwarded-For: unknown` header behind a
/// reverse proxy), ensuring malformed forwarding headers never bypass rate
/// limiting.
pub const UNKNOWN_REMOTE_RATE_LIMIT_IP: IpAddr = IpAddr::V4(Ipv4Addr::UNSPECIFIED);

/// Resolve the rate-limiter IP key: LAN callers are exempt (`None`), while
/// every non-LAN caller enters [`LoginRateLimiter`] (falling back to
/// [`UNKNOWN_REMOTE_RATE_LIMIT_IP`] when `client_ip` is unresolved).
pub fn effective_rate_limit_ip(client_ip: Option<IpAddr>, is_lan: bool) -> Option<IpAddr> {
    if is_lan {
        None
    } else {
        Some(client_ip.unwrap_or(UNKNOWN_REMOTE_RATE_LIMIT_IP))
    }
}
const LOGIN_RATE_LIMIT_WINDOW: Duration = Duration::from_secs(15 * 60);
const LOGIN_ACCOUNT_MAX_FAILURES: u32 = 5;
const LOGIN_ACCOUNT_LOCKOUT: Duration = Duration::from_secs(5 * 60);
const LOGIN_IP_MAX_FAILURES: u32 = 20;
const LOGIN_IP_LOCKOUT: Duration = Duration::from_secs(10 * 60);
const LOGIN_RATE_LIMIT_MAX_ENTRIES: usize = 16_384;

/// Normalize IPv4-mapped IPv6 addresses to IPv4 and bucket real IPv6 addresses
/// by their `/64` network prefix so a single `/64` subscriber cannot evade
/// limits or evict other entries by rotating interface identifiers.
fn normalize_rate_limit_ip(ip: IpAddr) -> IpAddr {
    match ip.to_canonical() {
        IpAddr::V4(v4) => IpAddr::V4(v4),
        IpAddr::V6(v6) => {
            let [a, b, c, d, ..] = v6.segments();
            IpAddr::V6(Ipv6Addr::new(a, b, c, d, 0, 0, 0, 0))
        }
    }
}

#[derive(Debug, Clone)]
struct LoginFailureWindow {
    failures: VecDeque<Instant>,
    in_flight: u32,
    locked_until: Option<Instant>,
    last_activity: Instant,
}

impl LoginFailureWindow {
    fn new(now: Instant, capacity: usize) -> Self {
        Self {
            failures: VecDeque::with_capacity(capacity),
            in_flight: 0,
            locked_until: None,
            last_activity: now,
        }
    }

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
        self.in_flight == 0
            && self.locked_until.is_none_or(|until| until <= now)
            && self
                .failures
                .back()
                .is_none_or(|&ts| now.saturating_duration_since(ts) >= window)
    }

    fn is_empty_and_idle(&self) -> bool {
        self.in_flight == 0 && self.failures.is_empty() && self.locked_until.is_none()
    }

    fn lockout_remaining(&self, now: Instant) -> Option<Duration> {
        self.locked_until
            .filter(|&until| until > now)
            .map(|until| until.saturating_duration_since(now))
    }

    fn capacity_wait(
        &mut self,
        now: Instant,
        max_failures: u32,
        lockout: Duration,
    ) -> Option<Duration> {
        if let Some(wait) = self.lockout_remaining(now) {
            return Some(wait);
        }
        if self.locked_until.is_some_and(|until| until <= now) {
            self.locked_until = None;
        }
        self.prune_before(now, LOGIN_RATE_LIMIT_WINDOW);
        let active = self.failures.len().saturating_add(self.in_flight as usize);
        (active >= max_failures as usize).then_some(lockout)
    }
}

#[derive(Default)]
struct LoginRateLimitState {
    accounts: HashMap<(IpAddr, String), LoginFailureWindow>,
    ips: HashMap<IpAddr, LoginFailureWindow>,
}

/// Bounded in-memory sliding-window brute-force limiter for public-network logins.
#[derive(Default)]
pub struct LoginRateLimiter {
    inner: StdMutex<LoginRateLimitState>,
}

/// RAII reservation of one in-flight login attempt against both IP and account
/// sliding windows. Dropping an unsettled guard (e.g. on service errors or
/// cancellation) automatically refunds the in-flight slot without recording a failure.
pub(crate) struct LoginAttemptGuard {
    limiter: Arc<LoginRateLimiter>,
    ip: IpAddr,
    account_key: String,
    settled: bool,
}

impl LoginAttemptGuard {
    pub(crate) fn bind_account(&mut self, account_key: &str) -> Result<(), Duration> {
        self.bind_account_at(Instant::now(), account_key)
    }

    fn bind_account_at(&mut self, now: Instant, account_key: &str) -> Result<(), Duration> {
        if self.settled || self.account_key == account_key {
            return Ok(());
        }
        let mut state = lock_unpoisoned(&self.limiter.inner);
        let next_key = (self.ip, account_key.to_owned());
        if let Some(wait) = state.accounts.get_mut(&next_key).and_then(|entry| {
            entry.capacity_wait(now, LOGIN_ACCOUNT_MAX_FAILURES, LOGIN_ACCOUNT_LOCKOUT)
        }) {
            return Err(wait);
        }
        let old_key = (self.ip, self.account_key.clone());
        LoginRateLimiter::release_in_flight(&mut state.accounts, &old_key);
        LoginRateLimiter::reserve_in_flight(
            &mut state.accounts,
            next_key,
            now,
            LOGIN_ACCOUNT_MAX_FAILURES as usize,
            LOGIN_RATE_LIMIT_MAX_ENTRIES,
        );
        account_key.clone_into(&mut self.account_key);
        Ok(())
    }

    pub(crate) fn record_failure(mut self) {
        self.record_failure_at(Instant::now());
    }

    fn record_failure_at(&mut self, now: Instant) {
        if self.settled {
            return;
        }
        self.settled = true;
        let mut state = lock_unpoisoned(&self.limiter.inner);
        let account_key = (self.ip, self.account_key.clone());
        if let Some(entry) = state.accounts.get_mut(&account_key) {
            entry.in_flight = entry.in_flight.saturating_sub(1);
        }
        if let Some(entry) = state.ips.get_mut(&self.ip) {
            entry.in_flight = entry.in_flight.saturating_sub(1);
        }
        LoginRateLimiter::bump_bucket(
            &mut state.accounts,
            account_key,
            now,
            LOGIN_ACCOUNT_MAX_FAILURES,
            LOGIN_ACCOUNT_LOCKOUT,
            LOGIN_RATE_LIMIT_MAX_ENTRIES,
        );
        LoginRateLimiter::bump_bucket(
            &mut state.ips,
            self.ip,
            now,
            LOGIN_IP_MAX_FAILURES,
            LOGIN_IP_LOCKOUT,
            LOGIN_RATE_LIMIT_MAX_ENTRIES,
        );
    }

    pub(crate) fn record_success(mut self) {
        if self.settled {
            return;
        }
        self.settled = true;
        let mut state = lock_unpoisoned(&self.limiter.inner);
        LoginRateLimiter::release_in_flight(&mut state.ips, &self.ip);
        let account_key = (self.ip, self.account_key.clone());
        let remove = if let Some(entry) = state.accounts.get_mut(&account_key) {
            entry.in_flight = entry.in_flight.saturating_sub(1);
            entry.failures.clear();
            entry.locked_until = None;
            entry.in_flight == 0
        } else {
            false
        };
        if remove {
            state.accounts.remove(&account_key);
        }
    }
}

impl Drop for LoginAttemptGuard {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        let mut state = lock_unpoisoned(&self.limiter.inner);
        let account_key = (self.ip, self.account_key.clone());
        LoginRateLimiter::release_in_flight(&mut state.accounts, &account_key);
        LoginRateLimiter::release_in_flight(&mut state.ips, &self.ip);
    }
}

impl LoginRateLimiter {
    pub(crate) fn try_acquire(
        limiter: &Arc<Self>,
        ip: IpAddr,
        account_key: &str,
    ) -> Result<LoginAttemptGuard, Duration> {
        Self::try_acquire_at(limiter, Instant::now(), ip, account_key)
    }

    fn try_acquire_at(
        limiter: &Arc<Self>,
        now: Instant,
        ip: IpAddr,
        account_key: &str,
    ) -> Result<LoginAttemptGuard, Duration> {
        let ip = normalize_rate_limit_ip(ip);
        let mut state = lock_unpoisoned(&limiter.inner);
        let ip_wait = state
            .ips
            .get_mut(&ip)
            .and_then(|entry| entry.capacity_wait(now, LOGIN_IP_MAX_FAILURES, LOGIN_IP_LOCKOUT));
        let account_bucket = (ip, account_key.to_owned());
        let account_wait = state.accounts.get_mut(&account_bucket).and_then(|entry| {
            entry.capacity_wait(now, LOGIN_ACCOUNT_MAX_FAILURES, LOGIN_ACCOUNT_LOCKOUT)
        });
        match (ip_wait, account_wait) {
            (Some(a), Some(b)) => return Err(a.max(b)),
            (Some(wait), None) | (None, Some(wait)) => return Err(wait),
            (None, None) => {}
        }
        Self::reserve_in_flight(
            &mut state.ips,
            ip,
            now,
            LOGIN_IP_MAX_FAILURES as usize,
            LOGIN_RATE_LIMIT_MAX_ENTRIES,
        );
        Self::reserve_in_flight(
            &mut state.accounts,
            account_bucket,
            now,
            LOGIN_ACCOUNT_MAX_FAILURES as usize,
            LOGIN_RATE_LIMIT_MAX_ENTRIES,
        );
        Ok(LoginAttemptGuard {
            limiter: Arc::clone(limiter),
            ip,
            account_key: account_key.to_owned(),
            settled: false,
        })
    }

    pub(crate) fn check(&self, ip: IpAddr, account_key: &str) -> Result<(), Duration> {
        self.check_at(Instant::now(), ip, account_key)
    }

    pub(crate) fn record_failure(&self, ip: IpAddr, account_key: &str) {
        self.record_failure_at(Instant::now(), ip, account_key);
    }

    pub(crate) fn record_success(&self, ip: IpAddr, account_key: &str) {
        let ip = normalize_rate_limit_ip(ip);
        let mut state = lock_unpoisoned(&self.inner);
        let key = (ip, account_key.to_owned());
        let remove = if let Some(entry) = state.accounts.get_mut(&key) {
            entry.failures.clear();
            entry.locked_until = None;
            entry.in_flight == 0
        } else {
            false
        };
        if remove {
            state.accounts.remove(&key);
        }
    }

    fn check_at(&self, now: Instant, ip: IpAddr, account_key: &str) -> Result<(), Duration> {
        let ip = normalize_rate_limit_ip(ip);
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

    fn record_failure_at(&self, now: Instant, ip: IpAddr, account_key: &str) {
        let ip = normalize_rate_limit_ip(ip);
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

    fn ensure_capacity<K: Eq + std::hash::Hash + Clone>(
        map: &mut HashMap<K, LoginFailureWindow>,
        key: &K,
        now: Instant,
        max_entries: usize,
    ) {
        if !map.contains_key(key) && map.len() >= max_entries {
            map.retain(|_, entry| !entry.is_expired(now, LOGIN_RATE_LIMIT_WINDOW));
            if map.len() >= max_entries
                && let Some(oldest_key) = map
                    .iter()
                    .filter(|(_, entry)| entry.in_flight == 0)
                    .min_by_key(|(_, entry)| entry.last_activity)
                    .or_else(|| map.iter().min_by_key(|(_, entry)| entry.last_activity))
                    .map(|(k, _)| k.clone())
            {
                map.remove(&oldest_key);
            }
        }
    }

    fn reserve_in_flight<K: Eq + std::hash::Hash + Clone>(
        map: &mut HashMap<K, LoginFailureWindow>,
        key: K,
        now: Instant,
        capacity: usize,
        max_entries: usize,
    ) {
        Self::ensure_capacity(map, &key, now, max_entries);
        let entry = map
            .entry(key)
            .or_insert_with(|| LoginFailureWindow::new(now, capacity));
        entry.in_flight = entry.in_flight.saturating_add(1);
        entry.last_activity = now;
    }

    fn release_in_flight<K: Eq + std::hash::Hash>(
        map: &mut HashMap<K, LoginFailureWindow>,
        key: &K,
    ) {
        let remove = if let Some(entry) = map.get_mut(key) {
            entry.in_flight = entry.in_flight.saturating_sub(1);
            entry.is_empty_and_idle()
        } else {
            false
        };
        if remove {
            map.remove(key);
        }
    }

    fn bump_bucket<K: Eq + std::hash::Hash + Clone>(
        map: &mut HashMap<K, LoginFailureWindow>,
        key: K,
        now: Instant,
        max_failures: u32,
        lockout: Duration,
        max_entries: usize,
    ) {
        Self::ensure_capacity(map, &key, now, max_entries);
        let entry = map
            .entry(key)
            .or_insert_with(|| LoginFailureWindow::new(now, max_failures as usize));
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
    use super::*;

    #[test]
    fn login_rate_limiter_enforces_account_and_ip_windows_and_clears_on_success()
    -> Result<(), Box<dyn std::error::Error>> {
        let limiter = LoginRateLimiter::default();
        let ip: IpAddr = "203.0.113.42".parse()?;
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
        let ip_sweep: IpAddr = "198.51.100.88".parse()?;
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
        let sliding_ip: IpAddr = "203.0.113.99".parse()?;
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

        let sliding_ip2: IpAddr = "203.0.113.100".parse()?;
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

    #[test]
    fn ipv6_addresses_in_same_64_prefix_share_buckets_and_mapped_ipv4_normalizes()
    -> Result<(), Box<dyn std::error::Error>> {
        let limiter = LoginRateLimiter::default();
        let start = Instant::now();

        for host in 1..=5_u16 {
            let addr: IpAddr = format!("2001:db8:abcd:1234::{host}").parse()?;
            assert!(limiter.check_at(start, addr, "alice").is_ok());
            limiter.record_failure_at(start, addr, "alice");
        }
        let rotated: IpAddr = "2001:db8:abcd:1234:ffff:eeee:dddd:cccc".parse()?;
        assert_eq!(
            limiter.check_at(start, rotated, "alice"),
            Err(LOGIN_ACCOUNT_LOCKOUT)
        );
        let different_prefix: IpAddr = "2001:db8:abcd:1235::1".parse()?;
        assert!(limiter.check_at(start, different_prefix, "alice").is_ok());

        let v4: IpAddr = "203.0.113.5".parse()?;
        let mapped: IpAddr = "::ffff:203.0.113.5".parse()?;
        for _ in 0..5 {
            limiter.record_failure_at(start, mapped, "bob");
        }
        assert_eq!(
            limiter.check_at(start, v4, "bob"),
            Err(LOGIN_ACCOUNT_LOCKOUT)
        );
        Ok(())
    }

    #[test]
    fn atomic_in_flight_reservation_blocks_concurrent_burst_and_refunds_on_drop()
    -> Result<(), Box<dyn std::error::Error>> {
        let limiter = Arc::new(LoginRateLimiter::default());
        let ip: IpAddr = "203.0.113.77".parse()?;
        let now = Instant::now();

        // 10 simultaneous login attempts for the same (ip, account): only 5 may proceed.
        let mut guards = Vec::new();
        for _ in 0..10 {
            match LoginRateLimiter::try_acquire_at(&limiter, now, ip, "alice") {
                Ok(guard) => guards.push(guard),
                Err(wait) => assert_eq!(wait, LOGIN_ACCOUNT_LOCKOUT),
            }
        }
        assert_eq!(guards.len(), LOGIN_ACCOUNT_MAX_FAILURES as usize);

        // Dropping an unsettled guard (e.g. DB/service error or cancel) refunds its slot.
        let refunded = guards.pop().ok_or("expected guard")?;
        drop(refunded);
        let replacement = LoginRateLimiter::try_acquire_at(&limiter, now, ip, "alice")
            .map_err(|_| "refunded slot must allow one retry")?;
        guards.push(replacement);
        assert!(LoginRateLimiter::try_acquire_at(&limiter, now, ip, "alice").is_err());

        // Committing all 5 in-flight failures locks out the bucket cleanly.
        for mut guard in guards {
            guard.record_failure_at(now);
        }
        assert_eq!(
            LoginRateLimiter::try_acquire_at(&limiter, now, ip, "alice").err(),
            Some(LOGIN_ACCOUNT_LOCKOUT)
        );

        // ID-based login binding to an already locked-out username must fail closed
        // and refund its temporary UUID bucket reservation on drop.
        let mut by_id = LoginRateLimiter::try_acquire_at(&limiter, now, ip, "uuid-1")
            .map_err(|_| "distinct initial key should acquire")?;
        assert_eq!(
            by_id.bind_account_at(now, "alice"),
            Err(LOGIN_ACCOUNT_LOCKOUT)
        );
        drop(by_id);

        // Successful login transfers and clears the resolved account bucket.
        let mut bob = LoginRateLimiter::try_acquire_at(&limiter, now, ip, "uuid-bob")
            .map_err(|_| "bob should acquire")?;
        bob.bind_account_at(now, "bob")
            .map_err(|_| "bob bind should succeed")?;
        bob.record_success();
        assert!(LoginRateLimiter::try_acquire_at(&limiter, now, ip, "bob").is_ok());
        Ok(())
    }

    #[test]
    fn effective_rate_limit_ip_never_exempts_unresolved_non_lan_clients()
    -> Result<(), std::net::AddrParseError> {
        let lan_ip: IpAddr = "192.168.1.10".parse()?;
        let wan_ip: IpAddr = "203.0.113.5".parse()?;

        assert_eq!(effective_rate_limit_ip(Some(lan_ip), true), None);
        assert_eq!(effective_rate_limit_ip(None, true), None);
        assert_eq!(effective_rate_limit_ip(Some(wan_ip), false), Some(wan_ip));
        assert_eq!(
            effective_rate_limit_ip(None, false),
            Some(UNKNOWN_REMOTE_RATE_LIMIT_IP)
        );
        assert_eq!(
            normalize_rate_limit_ip(UNKNOWN_REMOTE_RATE_LIMIT_IP),
            IpAddr::V4(Ipv4Addr::UNSPECIFIED)
        );
        Ok(())
    }
}
