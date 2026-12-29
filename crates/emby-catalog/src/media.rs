mod reads;
use crate::CatalogCacheStore;
use bytes::Bytes;
use dashmap::DashMap;
use emby_core::{
    config::{
        DEFAULT_ITEM_DETAIL_CACHE_LIMIT, MAX_ITEM_DETAIL_CACHE_LIMIT, MIN_ITEM_DETAIL_CACHE_LIMIT,
    },
    state::MediaResourceKind,
};
use std::collections::{BTreeSet, HashMap};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::sync::{RwLock as StdRwLock, atomic::AtomicUsize};
use std::time::{Duration, Instant};
use uuid::Uuid;
// Media-read payloads are intentionally short lived (currently at most one
// minute).  Keep their invalidation indexes longer than any payload so a
// library scan cannot leave a still-live value behind merely because a newer,
// shorter-lived key reset the set expiry.
const MEDIA_READ_INDEX_KEY: &str = "media-read-keys";
const MEDIA_READ_INDEX_TTL: Duration = Duration::from_secs(300);
const LOCAL_MEDIA_RESOURCE_KIND_CACHE_LIMIT: usize = 262_144;

#[derive(Clone)]
pub struct MediaReadCache {
    store: Option<Arc<dyn CatalogCacheStore>>,
    read_locks: Arc<emby_core::concurrency::KeyedAsyncLocks<String>>,
    /// Resource IDs are allocated from `emby_public_media_id_seq` and never
    /// remap to another table. Cache positive kind lookups so polymorphic item
    /// and image endpoints dispatch directly without repeating multi-table
    /// probes.
    media_resource_kinds: Arc<DashMap<i64, MediaResourceKind>>,

    /// A bounded first-level cache for hot item detail payloads owned by
    /// MediaReadCache so every caller (API routes, scanner, background workers)
    /// invalidates it coherently with Redis.
    item_detail_local_cache: Arc<StdRwLock<LocalItemDetailCache>>,
    media_read_cache_epoch: Arc<AtomicU64>,
    user_media_cache_epochs: Arc<DashMap<Uuid, u64>>,
    /// Advances only on catalog/artwork/global invalidations (never on per-user
    /// playstate updates), so shared catalog caches such as image target
    /// metadata stay hot while users play media.
    catalog_media_cache_epoch: Arc<AtomicU64>,
    item_detail_cache_limit: Arc<AtomicUsize>,
}

impl MediaReadCache {
    pub fn new(store: Option<Arc<dyn CatalogCacheStore>>) -> Self {
        Self {
            store,
            read_locks: Arc::default(),
            media_resource_kinds: Arc::new(DashMap::new()),
            item_detail_local_cache: Arc::default(),
            media_read_cache_epoch: Arc::new(AtomicU64::new(0)),
            user_media_cache_epochs: Arc::new(DashMap::new()),
            catalog_media_cache_epoch: Arc::new(AtomicU64::new(0)),
            item_detail_cache_limit: Arc::new(AtomicUsize::new(DEFAULT_ITEM_DETAIL_CACHE_LIMIT)),
        }
    }

    /// Cloned cache handles coalesce concurrent reads of the same payload.
    pub fn read_lock(&self, key: String) -> Arc<tokio::sync::Mutex<()>> {
        self.read_locks.lock_for(key)
    }

    pub fn clear_local(&self) {
        self.media_resource_kinds.clear();
        self.clear_local_media_read_cache();
    }
}

struct LocalItemDetailCacheEntry {
    value: LocalItemDetailCacheValue,
    expires_at: Instant,
    epoch: u64,
    user_epoch: u64,
    user: Option<Uuid>,
    item: Option<i64>,
}

#[derive(Default)]
struct CacheScope {
    invalidated_at: u64,
    entries: usize,
}

// All indexes change under the same write lock. Invalidations only mark
// affected scopes. Expiry-ordered eviction retires stale entries and their
// scope metadata without sweeping the map or retaining old versions of keys.
#[derive(Default)]
struct LocalItemDetailCache {
    entries: HashMap<Arc<str>, LocalItemDetailCacheEntry>,
    expiry: BTreeSet<(Instant, Arc<str>)>,
    users: HashMap<Uuid, CacheScope>,
    items: HashMap<i64, CacheScope>,
}

impl LocalItemDetailCache {
    fn is_entry_invalid(&self, entry: &LocalItemDetailCacheEntry, now: Instant) -> bool {
        let user = entry.user.and_then(|id| self.users.get(&id));
        let item = entry.item.and_then(|id| self.items.get(&id));
        entry.expires_at <= now
            || user.is_some_and(|scope| scope.invalidated_at > entry.user_epoch)
            || item.is_some_and(|scope| scope.invalidated_at > entry.epoch)
    }

    fn get(&self, key: &str) -> Option<&LocalItemDetailCacheValue> {
        let entry = self.entries.get(key)?;
        if self.is_entry_invalid(entry, Instant::now()) {
            return None;
        }
        Some(&entry.value)
    }

    fn invalidate_user(&mut self, user_id: Uuid, user_epoch: u64) {
        if let Some(scope) = self.users.get_mut(&user_id) {
            scope.invalidated_at = user_epoch;
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn insert(
        &mut self,
        key: String,
        value: LocalItemDetailCacheValue,
        ttl: Duration,
        epoch: u64,
        expected_user_epoch: Option<u64>,
        user_epochs: &DashMap<Uuid, u64>,
        limit: usize,
    ) {
        let (user, item) = item_detail_scopes(&key);
        let user_epoch = user
            .and_then(|id| user_epochs.get(&id).map(|v| *v))
            .unwrap_or(0);
        if let Some(expected_u) = expected_user_epoch
            && user_epoch != expected_u
        {
            return;
        }
        let key: Arc<str> = key.into();
        if let Some(old) = self.entries.remove(&key) {
            self.expiry.remove(&(old.expires_at, key.clone()));
            self.release_scopes(old);
        }
        self.trim_to(limit.saturating_sub(1));
        if let Some(id) = user {
            self.users.entry(id).or_default().entries += 1;
        }
        if let Some(id) = item {
            self.items.entry(id).or_default().entries += 1;
        }
        let expires_at = Instant::now() + ttl;
        self.expiry.insert((expires_at, key.clone()));
        self.entries.insert(
            key,
            LocalItemDetailCacheEntry {
                value,
                expires_at,
                epoch,
                user_epoch,
                user,
                item,
            },
        );
    }

    fn trim_to(&mut self, limit: usize) {
        if self.entries.len() <= limit {
            return;
        }
        let now = Instant::now();
        while let Some((expires_at, _)) = self.expiry.first() {
            if *expires_at > now {
                break;
            }
            let Some((_, key)) = self.expiry.pop_first() else {
                break;
            };
            if let Some(old) = self.entries.remove(&key) {
                self.release_scopes(old);
            }
        }
        if self.entries.len() > limit {
            let invalidated_keys: Vec<(Instant, Arc<str>)> = self
                .entries
                .iter()
                .filter(|(_, entry)| self.is_entry_invalid(entry, now))
                .map(|(key, entry)| (entry.expires_at, Arc::clone(key)))
                .collect();
            for (expires_at, key) in invalidated_keys {
                self.expiry.remove(&(expires_at, key.clone()));
                if let Some(old) = self.entries.remove(&key) {
                    self.release_scopes(old);
                }
            }
        }
        while self.entries.len() > limit {
            let Some((_, key)) = self.expiry.pop_first() else {
                break;
            };
            if let Some(old) = self.entries.remove(&key) {
                self.release_scopes(old);
            }
        }
    }

    fn release_scopes(&mut self, entry: LocalItemDetailCacheEntry) {
        if let Some(id) = entry.user {
            release_scope(&mut self.users, id);
        }
        if let Some(id) = entry.item {
            release_scope(&mut self.items, id);
        }
    }
}

fn release_scope<K: Eq + std::hash::Hash>(scopes: &mut HashMap<K, CacheScope>, id: K) {
    if let Some(scope) = scopes.get_mut(&id) {
        scope.entries -= 1;
        if scope.entries == 0 {
            scopes.remove(&id);
        }
    }
}

fn item_detail_scopes(key: &str) -> (Option<Uuid>, Option<i64>) {
    let mut parts = key.split(':');
    match (parts.next(), parts.next()) {
        (Some("item-detail"), Some("local")) if parts.next() == Some("user") => (
            parts.next().and_then(|id| id.parse().ok()),
            parts.next().and_then(|id| id.parse().ok()),
        ),
        (Some("item-detail"), Some("user")) => {
            let third = parts.next();
            if let Some(user_id) = third.and_then(|id| id.parse::<Uuid>().ok()) {
                (
                    Some(user_id),
                    parts.next().and_then(|id| id.parse::<i64>().ok()),
                )
            } else {
                (None, third.and_then(|id| id.parse::<i64>().ok()))
            }
        }
        (Some("item-detail"), Some("shared")) => {
            (None, parts.next().and_then(|id| id.parse().ok()))
        }
        (Some("show-episodes"), Some(user_id)) => (
            user_id.parse().ok(),
            parts.next().and_then(|id| id.parse().ok()),
        ),
        _ => (None, None),
    }
}

enum LocalItemDetailCacheValue {
    Json(serde_json::Value),
    Encoded(Bytes),
}

impl MediaReadCache {
    pub fn cached_item_detail_locally(&self, cache_key: &str) -> Option<serde_json::Value> {
        let cache = self
            .item_detail_local_cache
            .read()
            .unwrap_or_else(|e| e.into_inner());
        match cache.get(cache_key)? {
            LocalItemDetailCacheValue::Json(value) => Some(value.clone()),
            _ => None,
        }
    }

    pub fn cache_item_detail_locally(
        &self,
        cache_key: String,
        value: serde_json::Value,
        ttl: Duration,
    ) {
        self.insert_local_item_detail_cache(
            cache_key,
            LocalItemDetailCacheValue::Json(value),
            ttl,
            None,
            None,
        );
    }

    pub fn cache_item_detail_locally_if_current(
        &self,
        cache_key: String,
        value: serde_json::Value,
        ttl: Duration,
        expected_epoch: u64,
    ) {
        self.insert_local_item_detail_cache(
            cache_key,
            LocalItemDetailCacheValue::Json(value),
            ttl,
            Some(expected_epoch),
            None,
        );
    }

    pub fn cached_item_detail_response_locally(&self, cache_key: &str) -> Option<Bytes> {
        let cache = self
            .item_detail_local_cache
            .read()
            .unwrap_or_else(|e| e.into_inner());
        match cache.get(cache_key)? {
            LocalItemDetailCacheValue::Encoded(value) => Some(value.clone()),
            _ => None,
        }
    }

    pub fn cache_item_detail_response_locally(
        &self,
        cache_key: String,
        value: Bytes,
        ttl: Duration,
    ) {
        self.insert_local_item_detail_cache(
            cache_key,
            LocalItemDetailCacheValue::Encoded(value),
            ttl,
            None,
            None,
        );
    }

    pub fn cache_item_detail_response_locally_for_user_if_current(
        &self,
        cache_key: String,
        value: Bytes,
        ttl: Duration,
        expected_epoch: (u64, u64),
    ) {
        self.insert_local_item_detail_cache(
            cache_key,
            LocalItemDetailCacheValue::Encoded(value),
            ttl,
            Some(expected_epoch.0),
            Some(expected_epoch.1),
        );
    }

    pub fn item_detail_cache_limit(&self) -> usize {
        self.item_detail_cache_limit.load(Ordering::Relaxed)
    }

    pub fn set_item_detail_cache_limit(&self, limit: usize) {
        let clamped = limit.clamp(MIN_ITEM_DETAIL_CACHE_LIMIT, MAX_ITEM_DETAIL_CACHE_LIMIT);
        let mut cache = self.local_item_cache_mut();
        self.item_detail_cache_limit
            .store(clamped, Ordering::Relaxed);
        cache.trim_to(clamped);
    }

    fn local_item_cache_mut(&self) -> std::sync::RwLockWriteGuard<'_, LocalItemDetailCache> {
        self.item_detail_local_cache
            .write()
            .unwrap_or_else(|e| e.into_inner())
    }

    fn insert_local_item_detail_cache(
        &self,
        cache_key: String,
        value: LocalItemDetailCacheValue,
        ttl: Duration,
        expected_epoch: Option<u64>,
        expected_user_epoch: Option<u64>,
    ) {
        let mut cache = self.local_item_cache_mut();
        let current_epoch = self.media_read_cache_epoch();
        if let Some(expected) = expected_epoch
            && current_epoch != expected
        {
            return;
        }
        cache.insert(
            cache_key,
            value,
            ttl,
            current_epoch,
            expected_user_epoch,
            &self.user_media_cache_epochs,
            self.item_detail_cache_limit(),
        );
    }

    /// Shared by all clones. Readers can detect catalog/item invalidation during a cache fill.
    pub fn media_read_cache_epoch(&self) -> u64 {
        self.media_read_cache_epoch.load(Ordering::Acquire)
    }

    /// Combined `(global_epoch, user_epoch)` pair for user-scoped media read
    /// cache fills so per-user playstate heartbeats do not invalidate unrelated
    /// users or global catalog cache fills.
    pub fn user_media_read_cache_epoch(&self, user_id: Uuid) -> (u64, u64) {
        let global_epoch = self.media_read_cache_epoch();
        let user_epoch = self
            .user_media_cache_epochs
            .get(&user_id)
            .map(|entry| *entry)
            .unwrap_or(0);
        (global_epoch, user_epoch)
    }

    /// Epoch for catalog-wide metadata caches (such as image targets) that must
    /// survive per-user playstate updates while invalidating immediately on any
    /// catalog, artwork, or global cache clear.
    pub fn catalog_media_cache_epoch(&self) -> u64 {
        self.catalog_media_cache_epoch.load(Ordering::Acquire)
    }

    fn advance_media_read_cache_epoch(&self) -> u64 {
        self.media_read_cache_epoch.fetch_add(1, Ordering::AcqRel) + 1
    }

    fn advance_catalog_media_cache_epoch(&self) {
        self.catalog_media_cache_epoch
            .fetch_add(1, Ordering::AcqRel);
    }

    fn clear_local_media_read_cache(&self) {
        let old = {
            let mut cache = self.local_item_cache_mut();
            self.advance_media_read_cache_epoch();
            self.advance_catalog_media_cache_epoch();
            self.user_media_cache_epochs.clear();
            std::mem::take(&mut *cache)
        };
        drop(old);
    }

    pub async fn cached_media_read_json(&self, key: &str) -> Option<serde_json::Value> {
        let store = self.store.as_ref()?;
        store.get_json(key).await
    }

    /// Read a cache entry whose contents depend on one user's authorization
    /// or playback state. The user namespace is applied here so callers
    /// cannot accidentally share a logical key across accounts.
    pub async fn cached_user_media_read_json(
        &self,
        user_id: Uuid,
        key: &str,
    ) -> Option<serde_json::Value> {
        self.cached_media_read_json(&user_media_read_cache_key(user_id, key))
            .await
    }

    async fn cache_indexed_media_read_json(
        &self,
        user_id: Option<Uuid>,
        item_id: Option<i64>,
        key: &str,
        value: &serde_json::Value,
        ttl: Duration,
    ) {
        if self.store.is_none() {
            return;
        }
        if let Ok(encoded) = serde_json::to_vec(value) {
            self.cache_indexed_media_bytes(user_id, item_id, key, &encoded, ttl)
                .await;
        }
    }

    pub async fn cached_user_media_bytes(&self, user_id: Uuid, key: &str) -> Option<Bytes> {
        self.store
            .as_ref()?
            .get_encoded_json(&user_media_read_cache_key(user_id, key))
            .await
    }

    async fn cache_indexed_media_bytes(
        &self,
        user_id: Option<Uuid>,
        item_id: Option<i64>,
        key: &str,
        value: &[u8],
        ttl: Duration,
    ) {
        let Some(store) = &self.store else { return };
        let scoped_key = user_id.map(|id| user_media_read_cache_key(id, key));
        let key = scoped_key.as_deref().unwrap_or(key);
        let user_index = user_id.map(user_media_read_index_key);
        let item_index = item_id.map(item_detail_index_key);

        // The global index always comes first, followed by user and item when present.
        let mut indexes = [(MEDIA_READ_INDEX_KEY, MEDIA_READ_INDEX_TTL); 3];
        let mut count = 1;
        for index in user_index.iter().chain(&item_index) {
            indexes[count].0 = index;
            count += 1;
        }
        store
            .set_encoded_indexed(key, value, ttl, &indexes[..count])
            .await;
    }

    /// Store a response that is independent of an individual user's playback
    /// state and authorization.  It still participates in the global media
    /// invalidation set used after library and metadata changes.
    pub async fn cache_media_read_json(&self, key: &str, value: &serde_json::Value, ttl: Duration) {
        self.cache_indexed_media_read_json(None, None, key, value, ttl)
            .await;
    }

    pub async fn cache_media_read_json_if_current(
        &self,
        key: &str,
        value: &serde_json::Value,
        ttl: Duration,
        expected_epoch: u64,
    ) {
        if self.media_read_cache_epoch() != expected_epoch {
            return;
        }
        self.cache_media_read_json(key, value, ttl).await;
        if self.media_read_cache_epoch() != expected_epoch
            && let Some(store) = &self.store
        {
            let _ = store.delete_critical(key).await;
            let _ = store
                .remove_from_set_critical(MEDIA_READ_INDEX_KEY, key)
                .await;
        }
    }

    /// Store a media response whose contents are scoped to one user (for
    /// example library visibility or favourites).  The per-user index lets
    /// policy and play-state updates invalidate only that user's entries.
    pub async fn cache_user_media_read_json(
        &self,
        user_id: Uuid,
        key: &str,
        value: &serde_json::Value,
        ttl: Duration,
    ) {
        self.cache_indexed_media_read_json(Some(user_id), None, key, value, ttl)
            .await;
    }

    pub async fn cache_user_media_read_json_if_current(
        &self,
        user_id: Uuid,
        key: &str,
        value: &serde_json::Value,
        ttl: Duration,
        expected_epoch: (u64, u64),
    ) {
        if self.store.is_some()
            && let Ok(bytes) = serde_json::to_vec(value)
        {
            self.cache_user_media_bytes_if_current(user_id, None, key, &bytes, ttl, expected_epoch)
                .await;
        }
    }

    /// Store a shared item-detail JSON entry indexed under both the global
    /// media read set and this specific item's invalidation set so single-item
    /// media probes can invalidate just this title without flushing the global
    /// browse cache for all users.
    pub async fn cache_item_detail_json(
        &self,
        item_id: i64,
        key: &str,
        value: &serde_json::Value,
        ttl: Duration,
    ) {
        self.cache_indexed_media_read_json(None, Some(item_id), key, value, ttl)
            .await;
    }

    /// Store a user-scoped item-detail JSON entry indexed under the global,
    /// per-user, and per-item invalidation sets.
    pub async fn cache_user_item_detail_json(
        &self,
        user_id: Uuid,
        item_id: i64,
        key: &str,
        value: &serde_json::Value,
        ttl: Duration,
    ) {
        self.cache_indexed_media_read_json(Some(user_id), Some(item_id), key, value, ttl)
            .await;
    }

    pub async fn cache_user_item_detail_json_if_current(
        &self,
        user_id: Uuid,
        item_id: i64,
        key: &str,
        value: &serde_json::Value,
        ttl: Duration,
        expected_epoch: (u64, u64),
    ) {
        if self.store.is_some()
            && let Ok(bytes) = serde_json::to_vec(value)
        {
            self.cache_user_media_bytes_if_current(
                user_id,
                Some(item_id),
                key,
                &bytes,
                ttl,
                expected_epoch,
            )
            .await;
        }
    }

    pub async fn cache_user_media_bytes_if_current(
        &self,
        user_id: Uuid,
        item_id: Option<i64>,
        key: &str,
        bytes: &[u8],
        ttl: Duration,
        expected_epoch: (u64, u64),
    ) {
        let Some(store) = &self.store else { return };
        if self.user_media_read_cache_epoch(user_id) != expected_epoch {
            return;
        }
        self.cache_indexed_media_bytes(Some(user_id), item_id, key, bytes, ttl)
            .await;
        if self.user_media_read_cache_epoch(user_id) != expected_epoch {
            let scoped = user_media_read_cache_key(user_id, key);
            let _ = store.delete_critical(&scoped).await;
            let _ = store
                .remove_from_set_critical(&user_media_read_index_key(user_id), &scoped)
                .await;
            if let Some(id) = item_id {
                let _ = store
                    .remove_from_set_critical(&item_detail_index_key(id), &scoped)
                    .await;
            }
            let _ = store
                .remove_from_set_critical(MEDIA_READ_INDEX_KEY, &scoped)
                .await;
        }
    }

    /// Invalidate cached detail payloads for a specific set of item IDs
    /// without clearing unrelated items or global browse/home read caches.
    pub async fn invalidate_item_detail_caches(&self, item_ids: &[i64]) {
        if item_ids.is_empty() {
            return;
        }
        {
            let mut cache = self.local_item_cache_mut();
            let epoch = self.advance_media_read_cache_epoch();
            for id in item_ids {
                if let Some(scope) = cache.items.get_mut(id) {
                    scope.invalidated_at = epoch;
                }
            }
        }
        let Some(store) = &self.store else { return };
        let indexes: Vec<_> = item_ids
            .iter()
            .copied()
            .map(item_detail_index_key)
            .collect();
        store
            .delete_indexed_members_batch(&indexes, &[MEDIA_READ_INDEX_KEY])
            .await;
    }

    /// Library membership changes affect both visible roots and derived item responses.
    pub async fn invalidate_library_membership(&self, authorization: &crate::AuthorizationCache) {
        authorization.invalidate_all_visible_library_ids().await;
        self.invalidate_media_read_cache().await;
    }

    pub async fn invalidate_media_read_cache(&self) {
        self.clear_local_media_read_cache();
        let Some(store) = &self.store else { return };
        store
            .delete_indexed_members(MEDIA_READ_INDEX_KEY, &[])
            .await;
    }

    pub async fn invalidate_user_media_read_cache(&self, user_id: Uuid) {
        self.invalidate_users_media_read_cache(&[user_id]).await;
    }

    pub async fn invalidate_users_media_read_cache(&self, user_ids: &[Uuid]) {
        if user_ids.is_empty() {
            return;
        }
        {
            let mut cache = self.local_item_cache_mut();
            for &user_id in user_ids {
                let next_epoch = {
                    let mut entry = self.user_media_cache_epochs.entry(user_id).or_insert(0);
                    *entry += 1;
                    *entry
                };
                cache.invalidate_user(user_id, next_epoch);
            }
        }
        let Some(store) = &self.store else { return };
        let indexes: Vec<_> = user_ids
            .iter()
            .copied()
            .map(user_media_read_index_key)
            .collect();
        store
            .delete_indexed_members_batch(&indexes, &[MEDIA_READ_INDEX_KEY])
            .await;
    }

    pub fn cached_media_resource_kind(&self, id: i64) -> Option<MediaResourceKind> {
        self.media_resource_kinds.get(&id).map(|kind| *kind)
    }

    pub fn cache_media_resource_kind(&self, id: i64, kind: MediaResourceKind) {
        if !self.media_resource_kinds.contains_key(&id)
            && self.media_resource_kinds.len() >= LOCAL_MEDIA_RESOURCE_KIND_CACHE_LIMIT
        {
            self.media_resource_kinds.clear();
        }
        self.media_resource_kinds.insert(id, kind);
    }

    pub fn invalidate_media_resource_kind(&self, id: i64) {
        self.advance_media_read_cache_epoch();
        self.advance_catalog_media_cache_epoch();
        self.media_resource_kinds.remove(&id);
    }
}

fn user_media_read_cache_key(user_id: Uuid, key: &str) -> String {
    format!("user-media:{user_id}:{key}")
}

fn user_media_read_index_key(user_id: Uuid) -> String {
    format!("user-media-read-keys:{user_id}")
}

fn item_detail_index_key(item_id: i64) -> String {
    format!("item-detail-keys:{item_id}")
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn user_media_cache_keys_are_isolated_by_user() {
        let first = Uuid::from_u128(1);
        let second = Uuid::from_u128(2);

        assert_ne!(
            user_media_read_cache_key(first, "latest"),
            user_media_read_cache_key(second, "latest")
        );
    }

    #[tokio::test]
    async fn media_epoch_and_scope_generations_are_shared_across_clones() {
        let state = MediaReadCache::new(None);
        let reader = state.clone();
        let ttl = std::time::Duration::from_secs(60);
        let users = [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
        let keys = users.map(|id| format!("item-detail:local:user:{id}:42:fields=abc"));
        let put =
            |key: &str| state.cache_item_detail_locally(key.into(), serde_json::json!(1), ttl);
        let hit = |key: &str| reader.cached_item_detail_locally(key).is_some();
        let shared = "item-detail:shared:42";
        let other = "item-detail:shared:420";
        put(shared);
        put(other);
        for key in &keys {
            put(key);
        }
        let before = reader.media_read_cache_epoch();
        state.invalidate_item_detail_caches(&[]).await;
        state.invalidate_users_media_read_cache(&[]).await;
        assert_eq!(reader.media_read_cache_epoch(), before);
        // Per-user invalidation advances only per-user epochs without advancing
        // the global media_read_cache_epoch.
        state.invalidate_users_media_read_cache(&users[..2]).await;
        assert_eq!(reader.media_read_cache_epoch(), before);
        assert_eq!(reader.user_media_read_cache_epoch(users[0]), (before, 1));
        assert_eq!(reader.user_media_read_cache_epoch(users[1]), (before, 1));
        assert_eq!(reader.user_media_read_cache_epoch(users[2]), (before, 0));
        assert!(!hit(&keys[0]) && !hit(&keys[1]));
        assert!(hit(&keys[2]) && hit(shared));
        put(&keys[0]);
        assert!(hit(&keys[0]));
        state.invalidate_user_media_read_cache(users[2]).await;
        assert_eq!(reader.media_read_cache_epoch(), before);
        assert_eq!(reader.user_media_read_cache_epoch(users[2]), (before, 1));
        assert!(!hit(&keys[2]) && hit(&keys[0]));
        state.invalidate_item_detail_caches(&[42, 42, 999]).await;
        assert_eq!(reader.media_read_cache_epoch(), before + 1);
        assert_eq!(
            reader.user_media_read_cache_epoch(users[0]),
            (before + 1, 1)
        );
        assert!(!state.local_item_cache_mut().items.contains_key(&999));
        assert!(!hit(&keys[0]) && !hit(shared) && hit(other));
        put(shared);
        assert!(hit(shared) && !hit(&keys[0]));
        state.invalidate_media_read_cache().await;
        assert_eq!(reader.media_read_cache_epoch(), before + 2);
        assert!(!hit(shared) && !hit(other));
        put(shared);
        state.clear_local();
        assert_eq!(reader.media_read_cache_epoch(), before + 3);
        assert!(!hit(shared));
    }

    #[tokio::test]
    async fn capacity_eviction_retires_scope_and_expiry_metadata_on_replacement() {
        let state = MediaReadCache::new(None);
        state.set_item_detail_cache_limit(256);
        let ttl = std::time::Duration::from_secs(60);
        let short = std::time::Duration::from_secs(10);
        let key = format!("item-detail:local:user:{}:1", Uuid::new_v4());
        state.cache_item_detail_locally(key.clone(), serde_json::json!(1), short);
        state.cache_item_detail_locally(key.clone(), serde_json::json!(2), ttl);
        state.cache_item_detail_locally("item-detail:shared:2".into(), serde_json::json!(2), short);
        for i in 3..=257 {
            state.cache_item_detail_locally(
                format!("item-detail:shared:{i}"),
                serde_json::json!(i),
                ttl,
            );
        }
        assert_eq!(
            state.cached_item_detail_locally(&key),
            Some(serde_json::json!(2))
        );
        assert!(
            state
                .cached_item_detail_locally("item-detail:shared:2")
                .is_none()
        );
        let cache = state.local_item_cache_mut();
        assert_eq!(cache.entries.len(), 256);
        assert_eq!(cache.expiry.len(), 256);
        assert_eq!(cache.items.len(), 256);
        assert_eq!(cache.users.len(), 1);
        assert_eq!(cache.items[&1].entries, 1);
    }

    #[tokio::test]
    async fn item_detail_cache_limit_and_scoped_invalidation_preserve_unrelated_items() {
        let state = MediaReadCache::new(None);
        let user_id = Uuid::new_v4();
        let item_a = 100_i64;
        let item_b = 101_i64;
        let ttl = std::time::Duration::from_secs(60);

        state.cache_item_detail_locally(
            format!("item-detail:shared:{item_a}"),
            serde_json::json!({"id": "a"}),
            ttl,
        );
        state.cache_item_detail_response_locally(
            format!("item-detail:local:user:{user_id}:{item_a}:fields=abc"),
            bytes::Bytes::from_static(b"{}"),
            ttl,
        );
        state.cache_item_detail_locally(
            format!("item-detail:shared:{item_b}"),
            serde_json::json!({"id": "b"}),
            ttl,
        );

        state.invalidate_item_detail_caches(&[item_a]).await;
        assert!(
            state
                .cached_item_detail_locally(&format!("item-detail:shared:{item_a}"))
                .is_none()
        );
        assert!(
            state
                .cached_item_detail_response_locally(&format!(
                    "item-detail:local:user:{user_id}:{item_a}:fields=abc"
                ))
                .is_none()
        );
        assert!(
            state
                .cached_item_detail_locally(&format!("item-detail:shared:{item_b}"))
                .is_some()
        );

        // Dynamic cache limit shrinks cleanly to minimum bound (256)
        state.set_item_detail_cache_limit(512);
        assert_eq!(state.item_detail_cache_limit(), 512);
        for i in 0..300_i64 {
            state.cache_item_detail_locally(
                format!("item-detail:shared:{}", 1000 + i),
                serde_json::json!({"i": i}),
                ttl,
            );
        }
        state.set_item_detail_cache_limit(256);
        assert_eq!(state.item_detail_cache_limit(), 256);
        let cache = state.local_item_cache_mut();
        assert_eq!(cache.entries.len(), 256);
        assert_eq!(cache.expiry.len(), 256);
        assert_eq!(cache.items.len(), 256);
        assert!(cache.users.is_empty());
    }

    #[tokio::test]
    async fn show_episodes_local_cache_invalidates_per_user_and_globally() {
        let state = MediaReadCache::new(None);
        let user_a = Uuid::new_v4();
        let user_b = Uuid::new_v4();
        let series_id = 4242_i64;
        let ttl = std::time::Duration::from_secs(60);
        let key_a = format!("show-episodes:{user_a}:{series_id}:deadbeef");
        let key_b = format!("show-episodes:{user_b}:{series_id}:cafebabe");

        state.cache_item_detail_response_locally(
            key_a.clone(),
            bytes::Bytes::from_static(b"{\"Items\":[\"a\"]}"),
            ttl,
        );
        state.cache_item_detail_response_locally(
            key_b.clone(),
            bytes::Bytes::from_static(b"{\"Items\":[\"b\"]}"),
            ttl,
        );
        assert!(state.cached_item_detail_response_locally(&key_a).is_some());
        assert!(state.cached_item_detail_response_locally(&key_b).is_some());

        // Per-user invalidation clears only user_a's show-episodes cache.
        state.invalidate_user_media_read_cache(user_a).await;
        assert!(state.cached_item_detail_response_locally(&key_a).is_none());
        assert!(state.cached_item_detail_response_locally(&key_b).is_some());

        // Global invalidation clears remaining users as well.
        state.invalidate_media_read_cache().await;
        assert!(state.cached_item_detail_response_locally(&key_b).is_none());
    }

    #[tokio::test]
    async fn catalog_media_cache_epoch_survives_user_playstate_but_advances_on_catalog_invalidation()
     {
        let state = MediaReadCache::new(None);
        let user_id = Uuid::new_v4();
        let start = state.catalog_media_cache_epoch();

        // User playstate and single-item detail invalidations must not churn
        // catalog-wide artwork metadata caches.
        state.invalidate_user_media_read_cache(user_id).await;
        state.invalidate_item_detail_caches(&[42]).await;
        assert_eq!(state.catalog_media_cache_epoch(), start);

        // Catalog, resource-kind, and full cache invalidations advance immediately.
        state.invalidate_media_read_cache().await;
        assert_eq!(state.catalog_media_cache_epoch(), start + 1);
        state.invalidate_media_resource_kind(42);
        assert_eq!(state.catalog_media_cache_epoch(), start + 2);
        state.clear_local();
        assert_eq!(state.catalog_media_cache_epoch(), start + 3);
    }

    #[test]
    fn item_detail_scopes_extracts_user_and_item_for_all_key_variants() {
        let user_id = Uuid::new_v4();
        assert_eq!(
            super::item_detail_scopes(&format!("item-detail:user:{user_id}:42")),
            (Some(user_id), Some(42))
        );
        assert_eq!(
            super::item_detail_scopes(&format!("item-detail:user:{user_id}:42:fields=abc")),
            (Some(user_id), Some(42))
        );
        assert_eq!(
            super::item_detail_scopes(&format!("item-detail:local:user:{user_id}:99:fields=1")),
            (Some(user_id), Some(99))
        );
        assert_eq!(
            super::item_detail_scopes("item-detail:user:42"),
            (None, Some(42))
        );
        assert_eq!(
            super::item_detail_scopes("item-detail:shared:77"),
            (None, Some(77))
        );
    }

    #[tokio::test]
    async fn item_detail_if_current_guards_stale_fills_and_trim_prunes_invalidated_before_live() {
        let state = MediaReadCache::new(None);
        state.set_item_detail_cache_limit(256);
        let user_id = Uuid::new_v4();
        let long_ttl = std::time::Duration::from_secs(120);
        let short_ttl = std::time::Duration::from_secs(30);

        let stale_epoch = state.media_read_cache_epoch();
        state.invalidate_item_detail_caches(&[1]).await;
        state.cache_item_detail_locally_if_current(
            "item-detail:shared:1".into(),
            serde_json::json!({"stale": true}),
            long_ttl,
            stale_epoch,
        );
        assert!(
            state
                .cached_item_detail_locally("item-detail:shared:1")
                .is_none(),
            "stale reader must not stamp current epoch after invalidation"
        );

        let current_epoch = state.media_read_cache_epoch();
        state.cache_item_detail_locally_if_current(
            format!("item-detail:user:{user_id}:500"),
            serde_json::json!({"v": 1}),
            long_ttl,
            current_epoch,
        );
        assert!(
            state
                .cached_item_detail_locally(&format!("item-detail:user:{user_id}:500"))
                .is_some()
        );
        // Both user and item invalidations reach `item-detail:user:{uuid}:{item_id}`.
        state.invalidate_user_media_read_cache(user_id).await;
        assert!(
            state
                .cached_item_detail_locally(&format!("item-detail:user:{user_id}:500"))
                .is_none()
        );

        // Fill 128 long-TTL entries, invalidate them, then fill 256 short-TTL live entries:
        // trim_to must prune the 128 invalidated long-TTL entries instead of evicting live ones.
        state.invalidate_media_read_cache().await;
        for i in 0..128_i64 {
            state.cache_item_detail_locally(
                format!("item-detail:shared:{}", 2000 + i),
                serde_json::json!(i),
                long_ttl,
            );
        }
        let dead_ids: Vec<i64> = (2000..2128).collect();
        state.invalidate_item_detail_caches(&dead_ids).await;
        for i in 0..256_i64 {
            state.cache_item_detail_locally(
                format!("item-detail:shared:{}", 3000 + i),
                serde_json::json!(i),
                short_ttl,
            );
        }
        for i in 0..256_i64 {
            assert!(
                state
                    .cached_item_detail_locally(&format!("item-detail:shared:{}", 3000 + i))
                    .is_some(),
                "live short-TTL entry {i} must survive because invalidated slots were pruned first"
            );
        }
    }
}
