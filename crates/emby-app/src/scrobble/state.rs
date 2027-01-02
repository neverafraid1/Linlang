//! Account generations, per-user policy snapshots, logging and progress backoff.
use super::ScrobbleContext;
use crate::error::AppResult;
use chrono::Utc;
use dashmap::DashMap;
use emby_core::concurrency::InflightClaimSet;
use emby_db::repo::scrobble::DeliveryPolicy;
pub use emby_dto::admin::ScrobbleLogEntry;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Mutex as StdMutex;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use uuid::Uuid;

use super::client::{ScrobbleClient, ScrobbleRequestContext};
use super::provider::{ScrobbleProvider, ScrobbleRuntimeOverrides};

const MAX_LOG_ENTRIES_PER_ACCOUNT: usize = 50;
const LOG_ACTION_BYTES: usize = 64;
const LOG_DETAIL_BYTES: usize = 1024;

fn diagnostic(text: &str, limit: usize) -> String {
    // Do not truncate a credential mid-value before redaction, or keep the
    // original allocation in the per-account ring.
    if text.len() > limit {
        return "[oversized]".into();
    }
    let clean = emby_core::redaction::redact_log_text(text);
    let lower = clean.to_ascii_lowercase();
    if [
        "bearer",
        "basic ",
        "credential",
        "secret",
        "authorization",
        "device_code",
        "password",
        "token",
        "api_key",
        "api-key",
        "apikey",
        "cookie",
    ]
    .iter()
    .any(|marker| lower.contains(*marker))
    {
        return "[REDACTED]".into();
    }
    clean[..clean.floor_char_boundary(limit.min(clean.len()))]
        .chars()
        .map(|ch| if ch.is_control() { ' ' } else { ch })
        .collect()
}

pub const PROGRESS_RATE_LIMIT_BACKOFF: Duration = Duration::from_secs(10 * 60);

pub(super) type AccountKey = (Uuid, ScrobbleProvider);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CachedAccountPolicy {
    pub user_id: Uuid,
    pub provider: ScrobbleProvider,
    pub binding_version: i64,
    pub scrobble_enabled: bool,
    pub sync_manual_playstate: bool,
    pub sync_favorites: bool,
    pub excluded_library_ids: HashSet<i64>,
}

impl CachedAccountPolicy {
    pub(super) fn request_context<'a>(
        &self,
        state: &'a ScrobbleContext,
        scrobble: &'a ScrobbleState,
        rate_wait_budget: Duration,
        stop: &'a tokio::sync::watch::Receiver<bool>,
    ) -> ScrobbleRequestContext<'a> {
        ScrobbleRequestContext {
            state,
            scrobble,
            user_id: self.user_id,
            provider: self.provider,
            expected_binding_version: self.binding_version,
            rate_wait_budget,
            retry_on_rate_limit: true,
            delivery_stop: Some(stop),
            delivery_superseded: None,
        }
    }

    fn from_row(row: &DeliveryPolicy) -> Option<Self> {
        let provider = ScrobbleProvider::parse(&row.provider)?;
        Some(Self {
            user_id: row.user_id,
            provider,
            binding_version: row.binding_version,
            scrobble_enabled: row.scrobble_enabled,
            sync_manual_playstate: row.sync_manual_playstate,
            sync_favorites: row.sync_favorites,
            excluded_library_ids: row.excluded_library_ids.iter().copied().collect(),
        })
    }
}

#[derive(Default)]
struct CachedAccountsSnapshot {
    revision: u64,
    initialized: bool,
    permanent_failure: bool,
    by_user: HashMap<Uuid, Vec<(u64, CachedAccountPolicy)>>,
}

impl CachedAccountsSnapshot {
    /// A DB read that overlapped a newer publication cannot restore a
    /// disconnected account, even when it was absent from the old cache.
    fn publish(
        &mut self,
        observed: u64,
        user: Option<Uuid>,
        mut next: HashMap<Uuid, Vec<(u64, CachedAccountPolicy)>>,
    ) -> bool {
        if self.revision != observed {
            return false;
        }
        self.revision = self.revision.wrapping_add(1);
        for (id, policies) in &mut next {
            let current = self.by_user.get(id);
            for (generation, policy) in policies {
                // Keep already-queued events for an unaffected provider.
                *generation = current
                    .and_then(|list| list.iter().find(|(_, p)| p == policy))
                    .map_or(self.revision, |(old, _)| *old);
            }
        }
        if let Some(id) = user {
            self.by_user.remove(&id);
            self.by_user.extend(next);
        } else {
            self.by_user = next;
            self.initialized = true;
            self.permanent_failure = false;
        }
        true
    }

    fn remove(&mut self, id: Uuid, provider: Option<ScrobbleProvider>) {
        self.revision = self.revision.wrapping_add(1);
        if let Some(list) = self.by_user.get_mut(&id) {
            list.retain(|(_, p)| provider.is_some_and(|key| p.provider != key));
            if list.is_empty() {
                self.by_user.remove(&id);
            }
        }
    }
}

/// Process-wide singleton shared across HTTP routes (`HTTP services`), the real-time
/// `ScrobbleDispatcher`, and scheduled tasks (`scheduled_tasks.rs`).
pub struct ScrobbleState {
    pub client: ScrobbleClient,
    pub(super) snapshots: super::sync::LibrarySnapshots,
    accounts: RwLock<CachedAccountsSnapshot>,
    logs: DashMap<(Uuid, ScrobbleProvider), StdMutex<VecDeque<ScrobbleLogEntry>>>,
    progress_backoff_until: DashMap<AccountKey, Instant>,
    post_scrape_sync_seq: tokio::sync::watch::Sender<u64>,
    pub sync_inflight: InflightClaimSet<(Uuid, ScrobbleProvider)>,
}

impl Default for ScrobbleState {
    fn default() -> Self {
        Self::new()
    }
}

impl ScrobbleState {
    pub fn new() -> Self {
        Self::new_with_overrides(ScrobbleRuntimeOverrides::default())
    }

    /// Test-only constructor allowing integration tests to inject mock server
    /// base URLs and custom pacing without exposing any runtime override route.
    pub fn new_with_overrides(overrides: ScrobbleRuntimeOverrides) -> Self {
        let post_scrape_sync_seq = overrides
            .post_scrape_sync_tx
            .clone()
            .unwrap_or_else(|| tokio::sync::watch::channel(0).0);
        Self {
            client: ScrobbleClient::new(overrides),
            snapshots: Default::default(),
            accounts: RwLock::new(CachedAccountsSnapshot::default()),
            logs: DashMap::new(),
            progress_backoff_until: DashMap::new(),
            post_scrape_sync_seq,
            sync_inflight: InflightClaimSet::new(),
        }
    }

    pub fn subscribe_post_scrape_sync(&self) -> tokio::sync::watch::Receiver<u64> {
        self.post_scrape_sync_seq.subscribe()
    }

    pub(super) fn notify_post_scrape_sync_completed(&self) {
        self.post_scrape_sync_seq
            .send_modify(|seq| *seq = seq.wrapping_add(1));
    }

    pub fn is_progress_backed_off(&self, key: AccountKey) -> bool {
        self.is_progress_backed_off_at(key, Instant::now())
    }

    pub fn is_progress_backed_off_at(&self, key: AccountKey, now: Instant) -> bool {
        let Some(entry) = self.progress_backoff_until.get(&key) else {
            return false;
        };
        let until = *entry.value();
        drop(entry);
        if until > now {
            true
        } else {
            self.progress_backoff_until
                .remove_if(&key, |_, ts| *ts == until);
            false
        }
    }

    pub fn backoff_progress(&self, key: AccountKey, duration: Duration) {
        self.backoff_progress_at(key, Instant::now(), duration);
    }

    pub fn backoff_progress_at(&self, key: AccountKey, now: Instant, duration: Duration) {
        let until = now + duration.max(PROGRESS_RATE_LIMIT_BACKOFF);
        self.progress_backoff_until
            .entry(key)
            .and_modify(|existing| {
                if until > *existing {
                    *existing = until;
                }
            })
            .or_insert(until);
    }

    pub async fn reload(&self, state: &ScrobbleContext) -> AppResult<()> {
        let result = self.reload_scope(state, None).await;
        if result
            .as_ref()
            .is_err_and(|error| !error.is_retryable_db_error())
        {
            self.accounts.write().await.permanent_failure = true;
        }
        result
    }

    /// False closes the producer immediately when admission is rejected
    /// before either shutdown signal arrives.
    pub(super) async fn recover_initial(
        &self,
        state: &ScrobbleContext,
        shutdown: &mut tokio::sync::watch::Receiver<bool>,
        job_shutdown: &mut tokio::sync::watch::Receiver<bool>,
    ) -> bool {
        let mut delay = Duration::from_secs(1);
        loop {
            if super::client::is_cancelled(Some(shutdown))
                || super::client::is_cancelled(Some(job_shutdown))
            {
                return true;
            }
            {
                let cache = self.accounts.read().await;
                if cache.initialized || cache.permanent_failure {
                    return true;
                }
            }
            let Some(owner) = state.jobs.try_track_job() else {
                return false;
            };
            let result = self.reload(state).await;
            drop(owner);
            match result {
                Ok(()) => return true,
                Err(error) if error.is_retryable_db_error() => {
                    tracing::warn!(%error, "Retrying initial scrobble load")
                }
                Err(error) => {
                    tracing::error!(%error, "Scrobble initialization failed");
                    return true;
                }
            }
            tokio::select! {
                _ = emby_core::concurrency::wait_for_shutdown(shutdown) => return true,
                _ = emby_core::concurrency::wait_for_shutdown(job_shutdown) => return true,
                _ = tokio::time::sleep_until(tokio::time::Instant::now() + delay) => {}
            }
            delay = (delay * 2).min(Duration::from_secs(60));
        }
    }

    pub(crate) async fn reload_user(&self, state: &ScrobbleContext, user: Uuid) -> AppResult<()> {
        self.reload_scope(state, Some(user)).await
    }

    async fn reload_scope(&self, state: &ScrobbleContext, user: Option<Uuid>) -> AppResult<()> {
        use emby_db::repo::scrobble;
        loop {
            let observed = self.accounts.read().await.revision;
            let rows = scrobble::delivery_policies(&state.db, user).await?;
            let mut next = HashMap::<_, Vec<_>>::new();
            for row in rows {
                let policy = CachedAccountPolicy::from_row(&row).ok_or_else(|| {
                    crate::AppError::InternalError("Unknown saved scrobble provider".into())
                })?;
                next.entry(row.user_id).or_default().push((0, policy));
            }
            let mut cache = self.accounts.write().await;
            if !cache.publish(observed, user, next) {
                continue;
            }
            match user {
                Some(id) => state.set_user_active(id, cache.by_user.contains_key(&id)),
                None => state.sync_scrobble_active_users(cache.by_user.keys().copied()),
            }
            return Ok(());
        }
    }

    /// Caller holds the account's existing mutation lock through publication.
    pub(super) async fn remove_account(
        &self,
        state: &ScrobbleContext,
        user_id: Uuid,
        provider: ScrobbleProvider,
    ) {
        let mut cache = self.accounts.write().await;
        cache.remove(user_id, Some(provider));
        state.set_user_active(user_id, cache.by_user.contains_key(&user_id));
        self.progress_backoff_until.remove(&(user_id, provider));
    }

    #[cfg(test)]
    pub(super) async fn seed_policy(&self, policy: CachedAccountPolicy) {
        let mut accounts = self.accounts.write().await;
        accounts.initialized = true;
        accounts.by_user.insert(policy.user_id, vec![(1, policy)]);
    }

    pub async fn current_account_generation(&self, key: AccountKey) -> Option<u64> {
        self.accounts
            .read()
            .await
            .by_user
            .get(&key.0)?
            .iter()
            .find(|(_, policy)| policy.provider == key.1)
            .map(|(generation, _)| *generation)
    }

    pub async fn user_policies(&self, user_id: Uuid) -> Vec<(u64, CachedAccountPolicy)> {
        self.accounts
            .read()
            .await
            .by_user
            .get(&user_id)
            .cloned()
            .unwrap_or_default()
    }

    pub fn push_log(
        &self,
        user_id: Uuid,
        provider: ScrobbleProvider,
        action: impl AsRef<str>,
        success: bool,
        detail: impl AsRef<str>,
    ) {
        let entry = ScrobbleLogEntry {
            timestamp: Utc::now(),
            provider: provider.as_str().to_string(),
            action: diagnostic(action.as_ref(), LOG_ACTION_BYTES),
            success,
            detail: diagnostic(detail.as_ref(), LOG_DETAIL_BYTES),
        };
        let queue_lock = self
            .logs
            .entry((user_id, provider))
            .or_insert_with(|| StdMutex::new(VecDeque::with_capacity(MAX_LOG_ENTRIES_PER_ACCOUNT)));
        let mut guard = queue_lock.lock().unwrap_or_else(|e| e.into_inner());
        if guard.len() >= MAX_LOG_ENTRIES_PER_ACCOUNT {
            guard.pop_back();
        }
        guard.push_front(entry);
    }

    pub fn get_logs(&self, user_id: Uuid, provider: ScrobbleProvider) -> Vec<ScrobbleLogEntry> {
        let Some(entry) = self.logs.get(&(user_id, provider)) else {
            return Vec::new();
        };
        let guard = entry.lock().unwrap_or_else(|e| e.into_inner());
        guard.iter().cloned().collect()
    }

    pub fn clear_logs(&self, user_id: Uuid, provider: ScrobbleProvider) {
        self.logs.remove(&(user_id, provider));
    }

    pub(crate) async fn cleanup_user(&self, state: &ScrobbleContext, user_id: Uuid) {
        let mut cache = self.accounts.write().await;
        cache.remove(user_id, None);
        state.set_user_active(user_id, false);
        drop(cache);
        self.client.clear_user_memory(user_id);
        for provider in ScrobbleProvider::ALL {
            self.logs.remove(&(user_id, provider));
            self.progress_backoff_until.remove(&(user_id, provider));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diagnostics_bound_and_redact_both_fields() {
        let state = ScrobbleState::new();
        let key = (Uuid::new_v4(), ScrobbleProvider::Trakt);
        let huge = "密".repeat(100_000);
        state.push_log(key.0, key.1, &huge, true, &huge);
        state.push_log(
            key.0,
            key.1,
            "access_token=privateval",
            true,
            "line\nrefresh_token=privateval",
        );
        state.push_log(
            key.0,
            key.1,
            "Bearer privateval",
            false,
            "client_secret=privateval",
        );
        let logs = state.get_logs(key.0, key.1);
        assert_eq!(logs.len(), 3);
        for log in logs {
            assert!(log.action.len() <= LOG_ACTION_BYTES);
            assert!(log.detail.len() <= LOG_DETAIL_BYTES);
            for field in [log.action, log.detail] {
                assert!(!field.contains("privateval"));
                assert!(!field.contains(char::is_control));
            }
        }
    }

    #[test]
    fn a_stale_read_cannot_resurrect_a_removed_binding_or_user() {
        let user = Uuid::new_v4();
        let original = CachedAccountPolicy {
            user_id: user,
            provider: ScrobbleProvider::Trakt,
            binding_version: 1,
            scrobble_enabled: true,
            sync_manual_playstate: true,
            sync_favorites: false,
            excluded_library_ids: HashSet::new(),
        };
        let other = CachedAccountPolicy {
            provider: ScrobbleProvider::DuckLog,
            ..original.clone()
        };
        let fetched = HashMap::from([(user, vec![(0, original), (0, other.clone())])]);
        let mut cache = CachedAccountsSnapshot::default();
        assert!(cache.publish(0, None, fetched.clone()));
        let old = cache.revision;
        cache.remove(user, Some(ScrobbleProvider::Trakt));
        assert!(!cache.publish(old, Some(user), fetched.clone()));
        assert_eq!(cache.by_user[&user], [(old, other)]);
        assert!(cache.publish(cache.revision, Some(user), fetched.clone()));
        assert_ne!(cache.by_user[&user][0].0, old);
        assert_eq!(cache.by_user[&user][1].0, old);
        let in_flight = cache.revision;
        cache.remove(user, None);
        assert!(!cache.publish(in_flight, None, fetched));
        assert!(cache.by_user.is_empty());
    }
}
