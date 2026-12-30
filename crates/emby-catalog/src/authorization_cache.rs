use crate::user_policy::ParsedUserPolicy;
use dashmap::DashMap;
use emby_core::concurrency::lock_unpoisoned;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};
use std::time::{Duration, Instant};
use uuid::Uuid;

const AUTHORIZATION_TTL: Duration = Duration::from_secs(300);
const LOCAL_USER_CACHE_LIMIT: usize = 4096;

type UserEntries<T> = DashMap<Uuid, (Instant, T)>;

/// Atomic, immutable authorization snapshot binding a user's validated policy
/// and the exact set of visible library IDs derived from that policy.
///
/// Storing policy and visible libraries together eliminates cross-cache
/// tearing where an older policy could otherwise be combined with a newer
/// library list written after an administrative policy update.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UserAccessSnapshot {
    pub policy: Option<Arc<ParsedUserPolicy>>,
    pub visible_library_ids: Arc<[i64]>,
}

#[derive(Clone)]
pub struct AuthorizationCache {
    snapshots: Arc<UserEntries<Arc<UserAccessSnapshot>>>,
    user_policies: Arc<UserEntries<Arc<ParsedUserPolicy>>>,
    visible_library_ids_epoch: Arc<AtomicU64>,
    auth_cache_epoch: Arc<AtomicU64>,
    global_cache_epoch: Arc<AtomicU64>,
    publication: Arc<Mutex<()>>,
}

impl AuthorizationCache {
    pub fn new(auth_cache_epoch: Arc<AtomicU64>) -> Self {
        Self {
            snapshots: Arc::new(DashMap::new()),
            user_policies: Arc::new(DashMap::new()),
            visible_library_ids_epoch: Arc::new(AtomicU64::new(0)),
            auth_cache_epoch,
            global_cache_epoch: Arc::new(AtomicU64::new(0)),
            publication: Arc::default(),
        }
    }

    pub fn auth_cache_epoch(&self) -> u64 {
        self.auth_cache_epoch.load(Ordering::Acquire)
    }

    pub fn visible_library_ids_epoch(&self) -> u64 {
        self.visible_library_ids_epoch.load(Ordering::Acquire)
    }

    pub fn global_cache_epoch(&self) -> u64 {
        self.global_cache_epoch.load(Ordering::Acquire)
    }

    pub fn snapshot_epochs(&self) -> (u64, u64) {
        let _guard = lock_unpoisoned(&self.publication);
        (self.auth_cache_epoch(), self.visible_library_ids_epoch())
    }

    pub async fn cached_access_snapshot(&self, user_id: Uuid) -> Option<Arc<UserAccessSnapshot>> {
        let auth = self.auth_cache_epoch();
        let scope = self.visible_library_ids_epoch();
        let snapshot = cached(&self.snapshots, user_id)?;
        (self.auth_cache_epoch() == auth && self.visible_library_ids_epoch() == scope)
            .then_some(snapshot)
    }

    pub async fn cache_access_snapshot_if_current(
        &self,
        user_id: Uuid,
        snapshot: Arc<UserAccessSnapshot>,
        expected_epochs: (u64, u64),
    ) -> bool {
        let _guard = lock_unpoisoned(&self.publication);
        if self.auth_cache_epoch() == expected_epochs.0
            && self.visible_library_ids_epoch() == expected_epochs.1
        {
            if let Some(policy) = &snapshot.policy {
                publish(&self.user_policies, user_id, Arc::clone(policy));
            }
            publish(&self.snapshots, user_id, snapshot);
            return true;
        }
        false
    }

    pub async fn cached_parsed_policy(&self, user_id: Uuid) -> Option<Arc<ParsedUserPolicy>> {
        let epoch = self.auth_cache_epoch();
        let policy = cached(&self.user_policies, user_id)?;
        (self.auth_cache_epoch() == epoch).then_some(policy)
    }

    pub async fn cache_parsed_policy(&self, user_id: Uuid, policy: Arc<ParsedUserPolicy>) {
        let epoch = self.auth_cache_epoch();
        self.cache_parsed_policy_if_current(user_id, policy, epoch)
            .await;
    }

    pub async fn cache_parsed_policy_if_current(
        &self,
        user_id: Uuid,
        policy: Arc<ParsedUserPolicy>,
        expected_epoch: u64,
    ) {
        let _guard = lock_unpoisoned(&self.publication);
        if self.auth_cache_epoch() == expected_epoch {
            publish(&self.user_policies, user_id, policy);
        }
    }

    /// Strict convenience helper used when pre-warming from a freshly loaded
    /// user JSON policy. Corrupted policies are never cached.
    pub async fn cache_user_policy_if_current(
        &self,
        user_id: Uuid,
        policy: serde_json::Value,
        expected_epoch: u64,
    ) {
        if let Ok(parsed) = ParsedUserPolicy::parse(&policy) {
            self.cache_parsed_policy_if_current(user_id, Arc::new(parsed), expected_epoch)
                .await;
        }
    }

    /// Strict convenience helper used in tests and warm-up paths.
    pub async fn cache_user_policy(&self, user_id: Uuid, policy: serde_json::Value) {
        let epoch = self.auth_cache_epoch();
        self.cache_user_policy_if_current(user_id, policy, epoch)
            .await;
    }

    /// Returns cached visible library IDs from the atomic snapshot if present.
    pub async fn cached_visible_library_ids(&self, user_id: Uuid) -> Option<Vec<i64>> {
        self.cached_access_snapshot(user_id)
            .await
            .map(|snapshot| snapshot.visible_library_ids.to_vec())
    }

    // Publish the new HLS epoch only after the affected entries are gone.
    // Serializing this with local fills keeps stale DB reads from repopulating them.
    fn revoke(&self, clear: impl FnOnce()) {
        let _guard = lock_unpoisoned(&self.publication);
        clear();
        self.visible_library_ids_epoch
            .fetch_add(1, Ordering::AcqRel);
    }

    pub async fn invalidate_all_visible_library_ids(&self) {
        self.revoke(|| self.snapshots.clear());
    }

    /// Revoke immediately, even if the caller is cancelled before its next poll.
    pub fn invalidate_user(&self, user_id: Uuid) {
        self.revoke(|| {
            self.snapshots.remove(&user_id);
            self.user_policies.remove(&user_id);
            self.auth_cache_epoch.fetch_add(1, Ordering::AcqRel);
        });
    }

    pub fn invalidate_all(&self) {
        self.revoke(|| {
            self.snapshots.clear();
            self.user_policies.clear();
            self.auth_cache_epoch.fetch_add(1, Ordering::AcqRel);
            self.global_cache_epoch.fetch_add(1, Ordering::AcqRel);
        });
    }
}

fn cached<T: Clone>(entries: &UserEntries<T>, user: Uuid) -> Option<T> {
    let entry = entries.get(&user)?;
    (entry.0 > Instant::now()).then(|| entry.1.clone())
}

fn publish<T>(entries: &UserEntries<T>, user: Uuid, value: T) {
    let now = Instant::now();
    if !entries.contains_key(&user) && entries.len() >= LOCAL_USER_CACHE_LIMIT {
        entries.retain(|_, (expiry, _)| *expiry > now);
        if entries.len() >= LOCAL_USER_CACHE_LIMIT
            && let Some(oldest) = entries
                .iter()
                .min_by_key(|entry| entry.value().0)
                .map(|entry| *entry.key())
        {
            entries.remove(&oldest);
        }
    }
    entries.insert(user, (now + AUTHORIZATION_TTL, value));
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn cancellation_after_local_revocation_cannot_restore_a_stale_policy() {
        let cache = AuthorizationCache::new(Arc::default());
        let user = Uuid::new_v4();
        let neighbor = Uuid::new_v4();
        let epochs = cache.snapshot_epochs();
        let admin = Arc::new(ParsedUserPolicy::parse(&json!({"IsAdministrator": true})).unwrap());
        for id in [user, neighbor] {
            let snapshot = Arc::new(UserAccessSnapshot {
                policy: Some(Arc::clone(&admin)),
                visible_library_ids: Arc::from([1_i64, 2_i64]),
            });
            assert!(
                cache
                    .cache_access_snapshot_if_current(id, snapshot, epochs)
                    .await
            );
        }
        cache.invalidate_user(user);
        cache
            .cache_user_policy_if_current(user, json!({"IsAdministrator": true}), epochs.0)
            .await;
        let stale = Arc::new(UserAccessSnapshot {
            policy: Some(Arc::clone(&admin)),
            visible_library_ids: Arc::from([1_i64, 2_i64]),
        });
        assert!(
            !cache
                .cache_access_snapshot_if_current(user, stale, epochs)
                .await
        );
        assert!(cache.cached_parsed_policy(user).await.is_none());
        assert!(cache.cached_access_snapshot(user).await.is_none());
        assert!(cache.cached_parsed_policy(neighbor).await.is_some());
        assert_eq!(
            cache.cached_visible_library_ids(neighbor).await,
            Some(vec![1, 2])
        );
    }

    #[tokio::test]
    async fn expiring_a_scope_does_not_serve_its_stale_libraries_or_policy() {
        let cache = AuthorizationCache::new(Arc::default());
        let user = Uuid::new_v4();
        let parsed = Arc::new(ParsedUserPolicy::parse(&json!({})).unwrap());
        cache.snapshots.insert(
            user,
            (
                Instant::now(),
                Arc::new(UserAccessSnapshot {
                    policy: Some(Arc::clone(&parsed)),
                    visible_library_ids: Arc::from([42_i64]),
                }),
            ),
        );
        cache.user_policies.insert(user, (Instant::now(), parsed));
        assert!(cache.cached_visible_library_ids(user).await.is_none());
        assert!(cache.cached_parsed_policy(user).await.is_none());
    }
}
