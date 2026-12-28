use crate::CatalogCacheStore;
use dashmap::DashMap;
use emby_core::concurrency::lock_unpoisoned;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use uuid::Uuid;

const AUTHORIZATION_TTL: Duration = Duration::from_secs(300);
const LOCAL_USER_POLICY_CACHE_LIMIT: usize = 4096;

#[derive(Clone)]
pub struct AuthorizationCache {
    store: Option<Arc<dyn CatalogCacheStore>>,
    visible_library_ids: Arc<DashMap<Uuid, Vec<i64>>>,
    visible_library_ids_epoch: Arc<AtomicU64>,
    user_policies: Arc<DashMap<Uuid, (Instant, serde_json::Value)>>,
    auth_cache_epoch: Arc<AtomicU64>,
    global_cache_epoch: Arc<AtomicU64>,
    transitions: Arc<Mutex<Transitions>>,
}

#[derive(Default)]
struct Transitions {
    pending: usize,
    bypass_until: Option<Instant>,
    // Each in-flight shared fill owns a receiver. Revocation stops admission
    // before draining them, so a late SET cannot follow the critical DEL.
    fills: Option<watch::Sender<()>>,
}

impl Transitions {
    fn bypass_shared(&self) -> bool {
        self.pending != 0
            || self
                .bypass_until
                .is_some_and(|until| until > Instant::now())
    }

    fn admit_fill(&mut self) -> Option<watch::Receiver<()>> {
        if self.bypass_shared() {
            return None;
        }
        Some(
            self.fills
                .get_or_insert_with(|| watch::channel(()).0)
                .subscribe(),
        )
    }
}

struct Revocation<'a> {
    transitions: &'a Mutex<Transitions>,
    fills: Option<watch::Sender<()>>,
    complete: bool,
}

impl Revocation<'_> {
    fn finish(mut self, success: bool) {
        self.complete = success;
    }

    async fn drain(&self) {
        if let Some(fills) = &self.fills {
            fills.closed().await;
        }
    }
}

impl Drop for Revocation<'_> {
    fn drop(&mut self) {
        let mut state = lock_unpoisoned(self.transitions);
        state.pending -= 1;
        if !self.complete {
            // Failed or cancelled invalidation cannot make old Redis values
            // authoritative again. Read PostgreSQL until their TTL has elapsed.
            state.bypass_until = Some(Instant::now() + AUTHORIZATION_TTL);
        }
    }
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
            auth_cache_epoch,
            global_cache_epoch: Arc::new(AtomicU64::new(0)),
            transitions: Arc::default(),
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
        let ids = if let Some(store) = &self.store {
            if lock_unpoisoned(&self.transitions).bypass_shared() {
                return None;
            }
            store
                .visible_libraries(&format!("visible-libraries:{user_id}"))
                .await?
        } else {
            self.visible_library_ids.get(&user_id)?.clone()
        };
        (self.visible_library_ids_epoch() == epoch).then_some(ids)
    }

    pub async fn cache_visible_library_ids_if_current(
        &self,
        user_id: Uuid,
        library_ids: Vec<i64>,
        expected_epoch: u64,
    ) {
        let (store, _fill) = {
            let mut state = lock_unpoisoned(&self.transitions);
            if self.visible_library_ids_epoch() != expected_epoch {
                return;
            }
            let Some(store) = &self.store else {
                self.visible_library_ids.insert(user_id, library_ids);
                return;
            };
            let Some(fill) = state.admit_fill() else {
                return;
            };
            (store, fill)
        };
        store
            .set_json_indexed(
                &format!("visible-libraries:{user_id}"),
                &library_ids,
                AUTHORIZATION_TTL,
                &[("visible-library-keys", AUTHORIZATION_TTL)],
            )
            .await;
    }

    pub async fn cached_user_policy(&self, user_id: Uuid) -> Option<serde_json::Value> {
        let epoch = self.auth_cache_epoch();
        let policy = if let Some(store) = &self.store {
            if lock_unpoisoned(&self.transitions).bypass_shared() {
                return None;
            }
            store.get_json(&format!("user-policy:{user_id}")).await?
        } else {
            let entry = self.user_policies.get(&user_id)?;
            if entry.0 <= Instant::now() {
                return None;
            }
            entry.1.clone()
        };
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
        let (store, _fill) = {
            let mut state = lock_unpoisoned(&self.transitions);
            if self.auth_cache_epoch() != expected_epoch {
                return;
            }
            let Some(store) = &self.store else {
                let now = Instant::now();
                if !self.user_policies.contains_key(&user_id)
                    && self.user_policies.len() >= LOCAL_USER_POLICY_CACHE_LIMIT
                {
                    self.user_policies.retain(|_, (expiry, _)| *expiry > now);
                    if self.user_policies.len() >= LOCAL_USER_POLICY_CACHE_LIMIT {
                        let oldest = self
                            .user_policies
                            .iter()
                            .min_by_key(|entry| entry.value().0)
                            .map(|entry| *entry.key());
                        if let Some(oldest) = oldest {
                            self.user_policies.remove(&oldest);
                        }
                    }
                }
                self.user_policies
                    .insert(user_id, (now + AUTHORIZATION_TTL, policy));
                return;
            };
            let Some(fill) = state.admit_fill() else {
                return;
            };
            (store, fill)
        };
        store
            .set_json(
                &format!("user-policy:{user_id}"),
                &policy,
                AUTHORIZATION_TTL,
            )
            .await;
    }

    // Publish the new HLS epoch only after old local values are gone and
    // shared reads/fills are disabled. No mutex is held during Redis I/O.
    fn begin_revocation(&self, clear: impl FnOnce()) -> Revocation<'_> {
        let mut state = lock_unpoisoned(&self.transitions);
        state.pending += 1;
        clear();
        self.visible_library_ids_epoch
            .fetch_add(1, Ordering::AcqRel);
        Revocation {
            transitions: &self.transitions,
            fills: state.fills.clone(),
            complete: self.store.is_none(),
        }
    }

    pub async fn invalidate_all_visible_library_ids(&self) {
        let revoke = self.begin_revocation(|| self.visible_library_ids.clear());
        if let Some(store) = &self.store {
            revoke.drain().await;
            revoke.finish(
                store
                    .delete_indexed_members_critical("visible-library-keys", &[])
                    .await
                    .is_ok(),
            );
        }
    }

    /// Local revocation is synchronous. Callers can evict local sessions
    /// before polling either shared-cache deletion.
    pub fn invalidate_user(&self, user_id: Uuid) -> impl Future<Output = ()> + '_ {
        let revoke = self.begin_revocation(|| {
            self.visible_library_ids.remove(&user_id);
            self.user_policies.remove(&user_id);
            self.auth_cache_epoch.fetch_add(1, Ordering::AcqRel);
        });
        async move {
            if let Some(store) = &self.store {
                revoke.drain().await;
                let policy = store
                    .delete_critical(&format!("user-policy:{user_id}"))
                    .await;
                let visible = store
                    .delete_critical(&format!("visible-libraries:{user_id}"))
                    .await;
                revoke.finish(policy.is_ok() && visible.is_ok());
            }
        }
    }

    pub async fn invalidate_all<E>(
        &self,
        clear_shared: impl Future<Output = Result<(), E>>,
    ) -> Result<(), E> {
        let revoke = self.begin_revocation(|| {
            self.visible_library_ids.clear();
            self.user_policies.clear();
            self.auth_cache_epoch.fetch_add(1, Ordering::AcqRel);
            self.global_cache_epoch.fetch_add(1, Ordering::AcqRel);
        });
        revoke.drain().await;
        clear_shared.await?;
        revoke.finish(true);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CatalogCacheError;
    use serde_json::{Value, json};
    use tokio::sync::Notify;

    #[derive(Default)]
    struct DelayedStore {
        policy: Mutex<Option<Value>>,
        visible: Mutex<Option<Vec<i64>>>,
        release_write: Notify,
        release_delete: Notify,
    }

    #[async_trait::async_trait]
    impl CatalogCacheStore for DelayedStore {
        async fn get_json(&self, _: &str) -> Option<Value> {
            lock_unpoisoned(&self.policy).clone()
        }

        async fn visible_libraries(&self, _: &str) -> Option<Vec<i64>> {
            lock_unpoisoned(&self.visible).clone()
        }

        async fn set_json(&self, _: &str, value: &Value, _: Duration) {
            self.release_write.notified().await;
            *lock_unpoisoned(&self.policy) = Some(value.clone());
        }

        async fn set_json_indexed(
            &self,
            _: &str,
            value: &[i64],
            _: Duration,
            _: &[(&str, Duration)],
        ) {
            *lock_unpoisoned(&self.visible) = Some(value.to_vec());
        }

        async fn delete_critical(&self, key: &str) -> Result<(), CatalogCacheError> {
            if key.starts_with("user-policy:") {
                *lock_unpoisoned(&self.policy) = None;
                self.release_delete.notified().await;
            } else {
                *lock_unpoisoned(&self.visible) = None;
            }
            Ok(())
        }

        async fn get_encoded_json(&self, _: &str) -> Option<bytes::Bytes> {
            unreachable!()
        }
        async fn set_encoded_indexed(
            &self,
            _: &str,
            _: &[u8],
            _: Duration,
            _: &[(&str, Duration)],
        ) {
            unreachable!()
        }
        async fn remove_from_set_critical(
            &self,
            _: &str,
            _: &str,
        ) -> Result<(), CatalogCacheError> {
            unreachable!()
        }
        async fn delete_indexed_members_critical(
            &self,
            _: &str,
            _: &[&str],
        ) -> Result<(), CatalogCacheError> {
            unreachable!()
        }
        async fn delete_indexed_members(&self, _: &str, _: &[&str]) {
            unreachable!()
        }
        async fn delete_indexed_members_batch(&self, _: &[String], _: &[&str]) {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn revocation_drains_previous_fill_and_hides_shared_values_until_both_deletes_finish() {
        let store = Arc::new(DelayedStore::default());
        let cache = AuthorizationCache::new(Some(store.clone()), Arc::default());
        let user = Uuid::new_v4();
        let previous = cache.visible_library_ids_epoch();
        let unrestricted = json!({"EnableAllFolders": true});
        *lock_unpoisoned(&store.policy) = Some(unrestricted.clone());
        *lock_unpoisoned(&store.visible) = Some(vec![1, 2]);

        let fill = cache.cache_user_policy(user, unrestricted);
        tokio::pin!(fill);
        tokio::select! {
            biased;
            () = &mut fill => panic!("shared policy write should still be pending"),
            () = std::future::ready(()) => {}
        }
        let revoke = cache.invalidate_user(user);
        tokio::pin!(revoke);
        let current = cache.visible_library_ids_epoch();
        assert!(current > previous);
        assert_eq!(cache.cached_user_policy(user).await, None);
        assert_eq!(cache.cached_visible_library_ids(user).await, None);
        tokio::select! {
            biased;
            () = &mut revoke => panic!("revocation must wait for the previous fill"),
            () = std::future::ready(()) => {}
        }
        assert!(lock_unpoisoned(&store.policy).is_some());
        store.release_write.notify_one();
        fill.await;
        tokio::select! {
            biased;
            () = &mut revoke => panic!("second shared key has not been deleted yet"),
            () = std::future::ready(()) => {}
        }
        assert!(lock_unpoisoned(&store.policy).is_none());
        assert_eq!(cache.cached_visible_library_ids(user).await, None);
        cache
            .cache_visible_library_ids_if_current(user, vec![99], current)
            .await;
        assert_eq!(*lock_unpoisoned(&store.visible), Some(vec![1, 2]));
        store.release_delete.notify_one();
        revoke.await;
        assert_eq!(cache.cached_user_policy(user).await, None);
        assert_eq!(cache.cached_visible_library_ids(user).await, None);
        cache
            .cache_visible_library_ids_if_current(user, vec![1], current)
            .await;
        assert_eq!(cache.cached_visible_library_ids(user).await, Some(vec![1]));
    }

    #[tokio::test]
    async fn cancelling_revocation_cannot_reenable_a_stale_shared_policy() {
        let store = Arc::new(DelayedStore::default());
        let cache = AuthorizationCache::new(Some(store.clone()), Arc::default());
        let user = Uuid::new_v4();
        *lock_unpoisoned(&store.policy) = Some(json!({"EnableMediaPlayback": true}));
        assert!(cache.cached_user_policy(user).await.is_some());
        drop(cache.invalidate_user(user));
        assert_eq!(cache.cached_user_policy(user).await, None);
    }
}
