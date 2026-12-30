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

#[derive(Clone)]
pub struct AuthorizationCache {
    visible_library_ids: Arc<UserEntries<Vec<i64>>>,
    visible_library_ids_epoch: Arc<AtomicU64>,
    user_policies: Arc<UserEntries<serde_json::Value>>,
    auth_cache_epoch: Arc<AtomicU64>,
    global_cache_epoch: Arc<AtomicU64>,
    publication: Arc<Mutex<()>>,
}

impl AuthorizationCache {
    pub fn new(auth_cache_epoch: Arc<AtomicU64>) -> Self {
        Self {
            visible_library_ids: Arc::new(DashMap::new()),
            visible_library_ids_epoch: Arc::new(AtomicU64::new(0)),
            user_policies: Arc::new(DashMap::new()),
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

    pub async fn cached_visible_library_ids(&self, user_id: Uuid) -> Option<Vec<i64>> {
        let epoch = self.visible_library_ids_epoch();
        let ids = cached(&self.visible_library_ids, user_id)?;
        (self.visible_library_ids_epoch() == epoch).then_some(ids)
    }

    pub async fn cache_visible_library_ids_if_current(
        &self,
        user_id: Uuid,
        library_ids: Vec<i64>,
        expected_epoch: u64,
    ) {
        let _guard = lock_unpoisoned(&self.publication);
        if self.visible_library_ids_epoch() == expected_epoch {
            publish(&self.visible_library_ids, user_id, library_ids);
        }
    }

    pub async fn cached_user_policy(&self, user_id: Uuid) -> Option<serde_json::Value> {
        let epoch = self.auth_cache_epoch();
        let policy = cached(&self.user_policies, user_id)?;
        (self.auth_cache_epoch() == epoch).then_some(policy)
    }

    pub async fn cache_user_policy(&self, user_id: Uuid, policy: serde_json::Value) {
        let epoch = self.auth_cache_epoch();
        self.cache_user_policy_if_current(user_id, policy, epoch)
            .await;
    }

    pub async fn cache_user_policy_if_current(
        &self,
        user_id: Uuid,
        policy: serde_json::Value,
        expected_epoch: u64,
    ) {
        let _guard = lock_unpoisoned(&self.publication);
        if self.auth_cache_epoch() == expected_epoch {
            publish(&self.user_policies, user_id, policy);
        }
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
        self.revoke(|| self.visible_library_ids.clear());
    }

    /// Revoke immediately, even if the caller is cancelled before its next poll.
    pub fn invalidate_user(&self, user_id: Uuid) {
        self.revoke(|| {
            self.visible_library_ids.remove(&user_id);
            self.user_policies.remove(&user_id);
            self.auth_cache_epoch.fetch_add(1, Ordering::AcqRel);
        });
    }

    pub fn invalidate_all(&self) {
        self.revoke(|| {
            self.visible_library_ids.clear();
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
        let auth_epoch = cache.auth_cache_epoch();
        let scope_epoch = cache.visible_library_ids_epoch();
        for id in [user, neighbor] {
            cache
                .cache_user_policy(id, json!({"IsAdministrator": true}))
                .await;
            cache
                .cache_visible_library_ids_if_current(id, vec![1, 2], scope_epoch)
                .await;
        }
        cache.invalidate_user(user);
        cache
            .cache_user_policy_if_current(user, json!({"IsAdministrator": true}), auth_epoch)
            .await;
        cache
            .cache_visible_library_ids_if_current(user, vec![1, 2], scope_epoch)
            .await;
        assert!(cache.cached_user_policy(user).await.is_none());
        assert!(cache.cached_visible_library_ids(user).await.is_none());
        assert!(cache.cached_user_policy(neighbor).await.is_some());
        assert_eq!(
            cache.cached_visible_library_ids(neighbor).await,
            Some(vec![1, 2])
        );
    }

    #[tokio::test]
    async fn expiring_a_scope_does_not_serve_its_stale_libraries_or_policy() {
        let cache = AuthorizationCache::new(Arc::default());
        let user = Uuid::new_v4();
        cache
            .visible_library_ids
            .insert(user, (Instant::now(), vec![42]));
        cache
            .user_policies
            .insert(user, (Instant::now(), json!({})));
        assert!(cache.cached_visible_library_ids(user).await.is_none());
        assert!(cache.cached_user_policy(user).await.is_none());
    }
}
