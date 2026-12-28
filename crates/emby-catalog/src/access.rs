use crate::CatalogCacheStore;
use dashmap::DashMap;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::time::Duration;
use uuid::Uuid;
const LOCAL_USER_POLICY_TTL: Duration = Duration::from_secs(300);
const LOCAL_USER_POLICY_CACHE_LIMIT: usize = 4096;

#[derive(Clone)]
pub struct AuthorizationCache {
    store: Option<Arc<dyn CatalogCacheStore>>,
    /// 用户可见媒体库缓存: user_id -> library ids
    visible_library_ids: Arc<DashMap<Uuid, Vec<i64>>>,
    visible_library_ids_epoch: Arc<AtomicU64>,

    /// UserPolicy changes far less often than media browse requests. Keeping
    /// its JSON available avoids separately loading the same user for library
    /// visibility, rating, tag and download-policy checks in one request.
    user_policies: Arc<DashMap<Uuid, serde_json::Value>>,
    user_policy_local_expiry: Arc<DashMap<Uuid, std::time::Instant>>,

    auth_cache_epoch: Arc<AtomicU64>,
    global_cache_epoch: Arc<AtomicU64>,
}

impl AuthorizationCache {
    pub fn new(
        store: Option<Arc<dyn CatalogCacheStore>>,
        auth_cache_epoch: Arc<AtomicU64>,
    ) -> Self {
        Self {
            store,
            visible_library_ids: Arc::new(DashMap::new()),
            visible_library_ids_epoch: Arc::new(AtomicU64::new(0)),
            user_policies: Arc::new(DashMap::new()),
            user_policy_local_expiry: Arc::new(DashMap::new()),
            auth_cache_epoch,
            global_cache_epoch: Arc::new(AtomicU64::new(0)),
        }
    }
    pub fn auth_cache_epoch(&self) -> u64 {
        self.auth_cache_epoch.load(Ordering::Acquire)
    }

    pub fn clear_local(&self) {
        self.global_cache_epoch.fetch_add(1, Ordering::AcqRel);
        self.user_policies.clear();
        self.user_policy_local_expiry.clear();
        self.clear_local_visible_library_ids();
    }

    fn clear_local_visible_library_ids(&self) {
        self.visible_library_ids_epoch
            .fetch_add(1, Ordering::AcqRel);
        self.visible_library_ids.clear();
    }

    pub fn visible_library_ids_epoch(&self) -> u64 {
        self.visible_library_ids_epoch.load(Ordering::Acquire)
    }

    pub fn global_cache_epoch(&self) -> u64 {
        self.global_cache_epoch.load(Ordering::Acquire)
    }

    pub async fn cached_visible_library_ids(&self, user_id: Uuid) -> Option<Vec<i64>> {
        if let Some(store) = &self.store {
            return store
                .visible_libraries(&format!("visible-libraries:{user_id}"))
                .await;
        }
        self.visible_library_ids
            .get(&user_id)
            .map(|library_ids| library_ids.clone())
    }

    pub async fn cache_visible_library_ids(&self, user_id: Uuid, library_ids: Vec<i64>) {
        if let Some(store) = &self.store {
            let key = format!("visible-libraries:{user_id}");
            store
                .set_json_indexed(
                    &key,
                    &library_ids,
                    Duration::from_secs(300),
                    &[("visible-library-keys", Duration::from_secs(300))],
                )
                .await;
            return;
        }
        self.visible_library_ids.insert(user_id, library_ids);
    }

    pub async fn cache_visible_library_ids_if_current(
        &self,
        user_id: Uuid,
        library_ids: Vec<i64>,
        expected_epoch: u64,
    ) {
        if self.visible_library_ids_epoch() != expected_epoch {
            return;
        }
        self.cache_visible_library_ids(user_id, library_ids).await;
        // Invalidation can race either the local insert or the Redis write.
        if self.visible_library_ids_epoch() != expected_epoch {
            self.visible_library_ids.remove(&user_id);
            if let Some(store) = &self.store {
                let _ = store
                    .delete_critical(&format!("visible-libraries:{user_id}"))
                    .await;
            }
        }
    }

    /// Gets a current UserPolicy snapshot. When Redis is configured it is the
    /// sole cross-instance authority; otherwise the process-local DashMap is used.
    pub async fn cached_user_policy(&self, user_id: Uuid) -> Option<serde_json::Value> {
        if let Some(store) = &self.store {
            let key = format!("user-policy:{user_id}");
            return store.get_json(&key).await;
        }
        let now = std::time::Instant::now();
        if self
            .user_policy_local_expiry
            .get(&user_id)
            .is_some_and(|expiry| *expiry > now)
        {
            return self
                .user_policies
                .get(&user_id)
                .map(|policy| policy.clone());
        }
        self.user_policies.remove(&user_id);
        self.user_policy_local_expiry.remove(&user_id);
        None
    }

    fn insert_user_policy_locally(&self, user_id: Uuid, policy: serde_json::Value) {
        let now = std::time::Instant::now();
        if !self.user_policies.contains_key(&user_id)
            && self.user_policies.len() >= LOCAL_USER_POLICY_CACHE_LIMIT
        {
            prune_local_user_policy_cache(&self.user_policies, &self.user_policy_local_expiry, now);
        }
        self.user_policies.insert(user_id, policy);
        self.user_policy_local_expiry
            .insert(user_id, now + LOCAL_USER_POLICY_TTL);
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
        if self.auth_cache_epoch() != expected_epoch {
            return;
        }
        if let Some(store) = &self.store {
            let key = format!("user-policy:{user_id}");
            store.set_json(&key, &policy, LOCAL_USER_POLICY_TTL).await;
            if self.auth_cache_epoch() != expected_epoch {
                let _ = store.delete_critical(&key).await;
            }
            return;
        }
        self.insert_user_policy_locally(user_id, policy);
        if self.auth_cache_epoch() != expected_epoch {
            self.user_policies.remove(&user_id);
            self.user_policy_local_expiry.remove(&user_id);
        }
    }

    pub async fn invalidate_all_visible_library_ids(&self) {
        self.clear_local_visible_library_ids();
        if let Some(store) = &self.store {
            let _ = store
                .delete_indexed_members_critical("visible-library-keys", &[])
                .await;
        }
    }

    pub fn invalidate_local_user(&self, user_id: Uuid) {
        self.visible_library_ids_epoch
            .fetch_add(1, Ordering::AcqRel);
        self.visible_library_ids.remove(&user_id);
        self.user_policies.remove(&user_id);
        self.user_policy_local_expiry.remove(&user_id);
    }

    pub async fn invalidate_shared_user(&self, user_id: Uuid) {
        if let Some(store) = &self.store {
            let _ = store
                .delete_critical(&format!("visible-libraries:{user_id}"))
                .await;
            let _ = store
                .delete_critical(&format!("user-policy:{user_id}"))
                .await;
        }
    }
}
fn prune_local_user_policy_cache(
    policies: &DashMap<Uuid, serde_json::Value>,
    expiry: &DashMap<Uuid, std::time::Instant>,
    now: std::time::Instant,
) {
    let expired: Vec<Uuid> = expiry
        .iter()
        .filter(|entry| *entry.value() <= now)
        .map(|entry| *entry.key())
        .collect();
    for user_id in expired {
        policies.remove(&user_id);
        expiry.remove(&user_id);
    }
    if policies.len() >= LOCAL_USER_POLICY_CACHE_LIMIT {
        let excess = policies.len() - LOCAL_USER_POLICY_CACHE_LIMIT + 1;
        let mut by_expiry: Vec<(Uuid, std::time::Instant)> = expiry
            .iter()
            .map(|entry| (*entry.key(), *entry.value()))
            .collect();
        by_expiry.sort_unstable_by_key(|(_, expires_at)| *expires_at);
        for (user_id, _) in by_expiry.into_iter().take(excess) {
            policies.remove(&user_id);
            expiry.remove(&user_id);
        }
        if policies.len() >= LOCAL_USER_POLICY_CACHE_LIMIT {
            policies.clear();
            expiry.clear();
        }
    }
}
