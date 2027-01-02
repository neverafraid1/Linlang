mod flights;
mod reads;
pub use reads::MediaReadFailure;
type PersonPage = emby_db::repo::PagedResult<emby_db::repo::people::PersonRow>;
type SharedRead<T> = Result<T, MediaReadFailure>;
use crate::detail::SharedDetail;
use bytes::Bytes;
use dashmap::DashMap;
use emby_core::{
    concurrency::lock_unpoisoned,
    config::{
        DEFAULT_ITEM_DETAIL_CACHE_LIMIT, DEFAULT_MEDIA_CACHE_BYTES, DEFAULT_MEDIA_ENTRY_BYTES,
        MAX_ITEM_DETAIL_CACHE_LIMIT, MIN_ITEM_DETAIL_CACHE_LIMIT,
    },
    state::MediaResourceKind,
};
use emby_db::repo::items::TvFolder;
use flights::{Claim, Flights};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{
    Arc, RwLock as StdRwLock,
    atomic::{AtomicU64, AtomicUsize, Ordering},
};
use std::time::{Duration, Instant};
use uuid::Uuid;

const LOCAL_MEDIA_RESOURCE_KIND_CACHE_LIMIT: usize = 262_144;

/// Recursively estimate the serialized JSON byte footprint of `value` without
/// allocating a temporary `String` via `.to_string()`.
pub(crate) fn estimate_json_value_bytes(value: &serde_json::Value) -> usize {
    use serde_json::Value;
    match value {
        Value::Null => 4,
        Value::Bool(b) => {
            if *b {
                4
            } else {
                5
            }
        }
        Value::Number(_) => 16,
        Value::String(s) => s.len() + 2,
        Value::Array(arr) => {
            2 + arr
                .iter()
                .map(|elem| estimate_json_value_bytes(elem) + 1)
                .sum::<usize>()
        }
        Value::Object(map) => {
            2 + map
                .iter()
                .map(|(k, v)| k.len() + 4 + estimate_json_value_bytes(v))
                .sum::<usize>()
        }
    }
}

/// Explicit entity and sibling-version ownership attached to cached item detail
/// responses so restricted, oversized, and unrestricted cache fills share one
/// unified invalidation index.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DetailCacheScope {
    pub entity_id: i64,
    pub sibling_version_ids: Vec<i64>,
}

#[derive(Clone)]
pub struct MediaReadCache {
    shared_details: Arc<Flights<SharedRead<Arc<SharedDetail>>>>,
    responses: Arc<Flights<SharedRead<Bytes>>>,
    folders: Arc<Flights<SharedRead<Option<Arc<TvFolder>>>>>,
    person_pages: Arc<Flights<SharedRead<Arc<PersonPage>>>>,
    max_bytes: usize,
    max_entry_bytes: usize,
    /// Routing hint mapping public numeric IDs to their backing table.
    /// Cleared on deleted/bulk removals; callers still enforce existence and
    /// authorization on the resolved resource.
    media_resource_kinds: Arc<DashMap<i64, MediaResourceKind>>,
    resource_kind_epoch: Arc<AtomicU64>,
    resource_kind_publication: Arc<std::sync::Mutex<()>>,

    /// Bounded in-process cache for typed shared catalog details, TV folders,
    /// and short-lived per-user encoded detail/episode responses.
    item_detail_local_cache: Arc<StdRwLock<LocalItemDetailCache>>,
    media_read_cache_epoch: Arc<AtomicU64>,
    /// Advances only on catalog/artwork/global invalidations (never on per-user
    /// playstate updates), so shared catalog caches such as image target
    /// metadata stay hot while users play media.
    catalog_media_cache_epoch: Arc<AtomicU64>,
    item_detail_cache_limit: Arc<AtomicUsize>,
}

impl Default for MediaReadCache {
    fn default() -> Self {
        Self::new()
    }
}

impl MediaReadCache {
    pub fn new() -> Self {
        Self {
            shared_details: Arc::default(),
            responses: Arc::default(),
            folders: Arc::default(),
            person_pages: Arc::default(),
            max_bytes: DEFAULT_MEDIA_CACHE_BYTES,
            max_entry_bytes: DEFAULT_MEDIA_ENTRY_BYTES,
            media_resource_kinds: Arc::new(DashMap::new()),
            resource_kind_epoch: Arc::new(AtomicU64::new(0)),
            resource_kind_publication: Arc::new(std::sync::Mutex::new(())),
            item_detail_local_cache: Arc::default(),
            media_read_cache_epoch: Arc::new(AtomicU64::new(0)),
            catalog_media_cache_epoch: Arc::new(AtomicU64::new(0)),
            item_detail_cache_limit: Arc::new(AtomicUsize::new(DEFAULT_ITEM_DETAIL_CACHE_LIMIT)),
        }
    }

    pub fn set_byte_limits(&mut self, total: usize, entry: usize) {
        self.max_bytes = total;
        self.max_entry_bytes = entry;
    }

    fn admits(&self, bytes: usize) -> bool {
        bytes <= self.max_entry_bytes && bytes <= self.max_bytes
    }

    pub fn clear_local(&self) {
        self.clear_media_resource_kinds();
        self.clear_local_media_read_cache();
    }
}

struct LocalItemDetailCacheEntry {
    value: LocalItemDetailCacheValue,
    bytes: usize,
    expires_at: Instant,
    user: Option<Uuid>,
    item: Option<i64>,
    entity: Option<i64>,
}

struct LocalCacheInsert<'a> {
    key: String,
    value: LocalItemDetailCacheValue,
    scope: Option<&'a DetailCacheScope>,
    ttl: Duration,
    bytes: usize,
    expected_user_write: Option<u64>,
    limits: (usize, usize),
}

// Evict by the keys that actually exist. A hit only checks the expiry time.
#[derive(Default)]
struct LocalItemDetailCache {
    bytes: usize,
    entries: HashMap<Arc<str>, LocalItemDetailCacheEntry>,
    expiry: BTreeSet<(Instant, Arc<str>)>,
    users: HashMap<Uuid, HashSet<Arc<str>>>,
    // None groups episode pages, whose results can include any changed episode.
    items: HashMap<Option<i64>, HashSet<Arc<str>>>,
    // Entity-level index so mutating/probing/deleting any version invalidates
    // every sibling detail belonging to the same canonical entity.
    entities: HashMap<i64, HashSet<Arc<str>>>,
    // Maps cached version IDs (including siblings seen in SharedDetail) to their entity ID.
    version_entities: HashMap<i64, i64>,
    // Only a pending read needs to detect a concurrent playstate change.
    user_writes: HashMap<Uuid, u64>,
}

impl LocalItemDetailCache {
    fn get(&self, key: &str) -> Option<&LocalItemDetailCacheValue> {
        let entry = self.entries.get(key)?;
        (entry.expires_at > Instant::now()).then_some(&entry.value)
    }

    fn invalidate_user(&mut self, id: Uuid) {
        *self.user_writes.entry(id).or_default() += 1;
        if let Some(keys) = self.users.remove(&id) {
            for key in keys {
                self.remove(&key);
            }
        }
    }

    fn invalidate_entities_and_items(&mut self, entity_ids: &[i64], version_ids: &[i64]) {
        let mut target_entities: HashSet<i64> = entity_ids.iter().copied().collect();
        for &vid in version_ids {
            if let Some(&eid) = self.version_entities.get(&vid) {
                target_entities.insert(eid);
            }
        }
        let mut target_items: HashSet<i64> = version_ids.iter().copied().collect();
        if !target_entities.is_empty() {
            let sibling_versions: Vec<i64> = self
                .version_entities
                .iter()
                .filter_map(|(&vid, &eid)| target_entities.contains(&eid).then_some(vid))
                .collect();
            for vid in sibling_versions {
                target_items.insert(vid);
                self.version_entities.remove(&vid);
            }
            for eid in target_entities {
                if let Some(keys) = self.entities.remove(&eid) {
                    for key in keys {
                        self.remove(&key);
                    }
                }
            }
        }
        for item in std::iter::once(None).chain(target_items.into_iter().map(Some)) {
            if let Some(keys) = self.items.remove(&item) {
                for key in keys {
                    self.remove(&key);
                }
            }
        }
    }

    fn insert(&mut self, entry: LocalCacheInsert<'_>) {
        let LocalCacheInsert {
            key,
            value,
            scope,
            ttl,
            bytes,
            expected_user_write,
            limits: (limit, max_bytes),
        } = entry;
        let (user, item) = item_detail_scopes(&key);
        if let Some(expected) = expected_user_write
            && user
                .and_then(|id| self.user_writes.get(&id))
                .copied()
                .unwrap_or(0)
                != expected
        {
            return;
        }
        // Capture any fallback entity mapping BEFORE removing/trimming because
        // removing the sole entry for an entity clears `version_entities`.
        let fallback_entity = match &value {
            LocalItemDetailCacheValue::SharedDetail(detail) => Some(detail.entity_id),
            _ => scope
                .map(|s| s.entity_id)
                .or_else(|| item.and_then(|vid| self.version_entities.get(&vid).copied())),
        };
        self.remove(&key);
        self.trim_to(limit.saturating_sub(1), max_bytes - bytes);

        // Register entity/sibling mappings AFTER remove + trim so replacing or
        // trimming a sole existing entry never wipes out `version_entities`.
        let entity = match &value {
            LocalItemDetailCacheValue::SharedDetail(detail) => {
                for &vid in &detail.sibling_version_ids {
                    self.version_entities.insert(vid, detail.entity_id);
                }
                self.version_entities
                    .insert(detail.item_id, detail.entity_id);
                Some(detail.entity_id)
            }
            _ => {
                if let Some(scope) = scope {
                    for &vid in &scope.sibling_version_ids {
                        self.version_entities.insert(vid, scope.entity_id);
                    }
                    if let Some(vid) = item {
                        self.version_entities.insert(vid, scope.entity_id);
                    }
                    Some(scope.entity_id)
                } else if let Some(eid) = fallback_entity {
                    if let Some(vid) = item {
                        self.version_entities.insert(vid, eid);
                    }
                    Some(eid)
                } else {
                    None
                }
            }
        };
        let key: Arc<str> = key.into();
        self.bytes += bytes;
        if let Some(id) = user {
            self.users.entry(id).or_default().insert(key.clone());
        }
        self.items.entry(item).or_default().insert(key.clone());
        if let Some(eid) = entity {
            self.entities.entry(eid).or_default().insert(key.clone());
        }
        let expires_at = Instant::now() + ttl;
        self.expiry.insert((expires_at, key.clone()));
        self.entries.insert(
            key,
            LocalItemDetailCacheEntry {
                value,
                bytes,
                expires_at,
                user,
                item,
                entity,
            },
        );
    }

    fn trim_to(&mut self, limit: usize, max_bytes: usize) {
        while self.entries.len() > limit || self.bytes > max_bytes {
            let Some((_, key)) = self.expiry.first().cloned() else {
                break;
            };
            self.remove(&key);
        }
    }

    // Replacement, expiry and explicit invalidation release the same indexes.
    fn remove(&mut self, key: &str) {
        let Some((key, entry)) = self.entries.remove_entry(key) else {
            return;
        };
        self.bytes -= entry.bytes;
        if let Some(id) = entry.user {
            unlink_key(&mut self.users, id, &key);
        }
        unlink_key(&mut self.items, entry.item, &key);
        if let Some(eid) = entry.entity {
            unlink_key(&mut self.entities, eid, &key);
            if !self.entities.contains_key(&eid) {
                self.version_entities.retain(|_, &mut mapped| mapped != eid);
            }
        }
        self.expiry.remove(&(entry.expires_at, key));
    }
}

fn unlink_key<K: Eq + std::hash::Hash>(
    index: &mut HashMap<K, HashSet<Arc<str>>>,
    id: K,
    key: &str,
) {
    if let Some(keys) = index.get_mut(&id) {
        keys.remove(key);
        if keys.is_empty() {
            index.remove(&id);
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
        (Some("tv-folder"), Some(id)) => (None, id.parse().ok()),
        // A series ID is not the ID of any of the returned episodes.
        (Some("show-episodes"), Some(user_id)) => (user_id.parse().ok(), None),
        _ => (None, None),
    }
}

enum LocalItemDetailCacheValue {
    TvFolder(Arc<emby_db::repo::items::TvFolder>),
    SharedDetail(Arc<SharedDetail>),
    Encoded(Bytes),
}

impl MediaReadCache {
    /// Series and season facts are shared by episode lists, latest, detail
    /// and playlists. Keep the same bounded storage and invalidation as items.
    /// A restricted lookup always lets PostgreSQL check the parent policy.
    pub async fn tv_folders(
        &self,
        pool: &emby_db::PgPool,
        ids: &[i64],
        images: bool,
        policy: emby_db::repo::VisibilityPolicy<'_>,
    ) -> emby_db::DbResult<Vec<Arc<emby_db::repo::items::TvFolder>>> {
        use emby_db::repo::items::visible_tv_folders;
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        // One lookup per parent, independent of episode order and duplication.
        let mut remaining = ids.to_vec();
        remaining.sort_unstable();
        remaining.dedup();
        if policy.is_restricted() {
            return Ok(visible_tv_folders(pool, &remaining, images, policy)
                .await?
                .into_iter()
                .map(Arc::new)
                .collect());
        }
        let epoch = self.media_read_cache_epoch();
        let mut found = Vec::with_capacity(ids.len());
        while !remaining.is_empty() {
            let mut missing = Vec::new();
            let mut loaders = HashMap::new();
            let mut waiting = Vec::new();
            {
                let cache = self
                    .item_detail_local_cache
                    .read()
                    .unwrap_or_else(|e| e.into_inner());
                for id in remaining.drain(..) {
                    let key = format!("tv-folder:{id}:{images}");
                    if let Some(LocalItemDetailCacheValue::TvFolder(folder)) = cache.get(&key) {
                        found.push(folder.clone());
                        continue;
                    }
                    match self.folders.claim(format!("{epoch}:{key}")) {
                        Claim::Load(loader) => {
                            missing.push(id);
                            loaders.insert(id, (key, loader));
                        }
                        Claim::Wait(wait) => waiting.push((id, wait)),
                    }
                }
            }
            // Publish all claims owned by this page before awaiting overlapping pages.
            if !missing.is_empty() {
                let rows = match visible_tv_folders(pool, &missing, images, policy).await {
                    Ok(rows) => rows,
                    Err(error) => {
                        for (_, loader) in loaders.into_values() {
                            loader.publish(Err((&error).into()));
                        }
                        return Err(error);
                    }
                };
                for folder in rows {
                    let Some((key, loader)) = loaders.remove(&folder.id) else {
                        continue;
                    };
                    let folder = Arc::new(folder);
                    self.insert_local_item_detail_cache(
                        key,
                        LocalItemDetailCacheValue::TvFolder(folder.clone()),
                        None,
                        crate::detail::ITEM_DETAIL_SHARED_CACHE_TTL,
                        Some(epoch),
                        None,
                    );
                    loader.publish(Ok(Some(folder.clone())));
                    found.push(folder);
                }
                for (_, loader) in loaders.into_values() {
                    loader.publish(Ok(None));
                }
            }
            for (id, wait) in waiting {
                match wait.result().await {
                    Some(result) => found.extend(result?),
                    None => remaining.push(id),
                }
            }
        }
        Ok(found)
    }

    pub fn cached_shared_detail(&self, item_id: i64) -> Option<Arc<SharedDetail>> {
        let key = crate::detail::shared_item_detail_cache_key(item_id);
        let cache = self
            .item_detail_local_cache
            .read()
            .unwrap_or_else(|e| e.into_inner());
        match cache.get(&key)? {
            LocalItemDetailCacheValue::SharedDetail(detail) => Some(Arc::clone(detail)),
            _ => None,
        }
    }

    pub fn cached_item_detail_locally(&self, cache_key: &str) -> Option<serde_json::Value> {
        serde_json::from_slice(&self.cached_item_detail_response_locally(cache_key)?).ok()
    }

    pub fn cache_item_detail_locally(
        &self,
        cache_key: String,
        value: serde_json::Value,
        ttl: Duration,
    ) {
        self.insert_local_item_detail_cache(
            cache_key,
            LocalItemDetailCacheValue::Encoded(Bytes::from(value.to_string())),
            None,
            ttl,
            None,
            None,
        );
    }

    #[cfg(test)]
    fn cache_item_detail_locally_if_current(
        &self,
        cache_key: String,
        value: serde_json::Value,
        ttl: Duration,
        expected_epoch: u64,
    ) {
        self.insert_local_item_detail_cache(
            cache_key,
            LocalItemDetailCacheValue::Encoded(Bytes::from(value.to_string())),
            None,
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
            None,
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
        self.cache_item_detail_response_locally_for_user_if_current_scoped(
            cache_key,
            value,
            None,
            ttl,
            expected_epoch,
        );
    }

    pub fn cache_item_detail_response_locally_for_user_if_current_scoped(
        &self,
        cache_key: String,
        value: Bytes,
        scope: Option<&DetailCacheScope>,
        ttl: Duration,
        expected_epoch: (u64, u64),
    ) {
        self.insert_local_item_detail_cache(
            cache_key,
            LocalItemDetailCacheValue::Encoded(value),
            scope,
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
        cache.trim_to(clamped, self.max_bytes);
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
        scope: Option<&DetailCacheScope>,
        ttl: Duration,
        expected_epoch: Option<u64>,
        expected_user_epoch: Option<u64>,
    ) {
        let bytes = match &value {
            LocalItemDetailCacheValue::Encoded(bytes) => bytes.len(),
            LocalItemDetailCacheValue::SharedDetail(detail) => detail.estimated_bytes,
            LocalItemDetailCacheValue::TvFolder(folder) => {
                std::mem::size_of::<TvFolder>()
                    + folder.name.len()
                    + folder.r#type.len()
                    + estimate_json_value_bytes(&folder.image_tags)
                    + estimate_json_value_bytes(&folder.backdrop_image_tags)
            }
        };
        if !self.admits(bytes) {
            return;
        }
        let mut cache = self.local_item_cache_mut();
        let current_epoch = self.media_read_cache_epoch();
        if let Some(expected) = expected_epoch
            && current_epoch != expected
        {
            return;
        }
        cache.insert(LocalCacheInsert {
            key: cache_key,
            value,
            scope,
            ttl,
            bytes,
            expected_user_write: expected_user_epoch,
            limits: (self.item_detail_cache_limit(), self.max_bytes),
        });
    }

    /// Shared by all clones. Readers can detect catalog/item invalidation during a cache fill.
    pub fn media_read_cache_epoch(&self) -> u64 {
        self.media_read_cache_epoch.load(Ordering::Acquire)
    }

    /// Combined `(global_epoch, user_epoch)` pair for user-scoped media read
    /// cache fills so per-user playstate heartbeats do not invalidate unrelated
    /// users or global catalog cache fills.
    pub fn user_media_read_cache_epoch(&self, user_id: Uuid) -> (u64, u64) {
        let cache = self
            .item_detail_local_cache
            .read()
            .unwrap_or_else(|e| e.into_inner());
        (
            self.media_read_cache_epoch(),
            cache.user_writes.get(&user_id).copied().unwrap_or(0),
        )
    }

    /// Epoch for catalog-wide metadata caches (such as image targets) that must
    /// survive per-user playstate updates while invalidating immediately on any
    /// catalog, artwork, or global cache clear.
    pub fn catalog_media_cache_epoch(&self) -> u64 {
        self.catalog_media_cache_epoch.load(Ordering::Acquire)
    }

    fn advance_media_read_cache_epoch(&self) {
        self.media_read_cache_epoch.fetch_add(1, Ordering::AcqRel);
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
            std::mem::take(&mut *cache)
        };
        drop(old);
    }

    /// Invalidate every cached detail belonging to `entity_ids` or `item_ids`
    /// (including sibling versions sharing any resolved entity and all episode
    /// list pages).
    pub async fn invalidate_media_entities_and_versions(
        &self,
        entity_ids: &[i64],
        item_ids: &[i64],
    ) {
        if entity_ids.is_empty() && item_ids.is_empty() {
            return;
        }
        let mut cache = self.local_item_cache_mut();
        self.advance_media_read_cache_epoch();
        cache.invalidate_entities_and_items(entity_ids, item_ids);
    }

    pub async fn invalidate_media_entities(&self, entity_ids: &[i64]) {
        self.invalidate_media_entities_and_versions(entity_ids, &[])
            .await;
    }

    pub async fn invalidate_media_versions(&self, item_ids: &[i64]) {
        self.invalidate_media_entities_and_versions(&[], item_ids)
            .await;
    }

    /// Atomically invalidates resource-kind hints for removed versions, sibling
    /// details for affected entities (including entities that retain surviving
    /// versions), surviving parent TV folder/detail entries, episode list pages,
    /// and catalog image-target epochs after real-time or manual media deletion commits.
    pub fn invalidate_deleted_media(
        &self,
        deleted_version_ids: &[i64],
        affected_entity_ids: &[i64],
        affected_parent_version_ids: &[i64],
    ) {
        if deleted_version_ids.is_empty()
            && affected_entity_ids.is_empty()
            && affected_parent_version_ids.is_empty()
        {
            return;
        }
        {
            let _guard = lock_unpoisoned(&self.resource_kind_publication);
            self.resource_kind_epoch.fetch_add(1, Ordering::AcqRel);
            for &id in deleted_version_ids {
                self.media_resource_kinds.remove(&id);
            }
        }
        let mut cache = self.local_item_cache_mut();
        self.advance_media_read_cache_epoch();
        self.advance_catalog_media_cache_epoch();
        let mut evicted_items =
            Vec::with_capacity(deleted_version_ids.len() + affected_parent_version_ids.len());
        evicted_items.extend_from_slice(deleted_version_ids);
        evicted_items.extend_from_slice(affected_parent_version_ids);
        cache.invalidate_entities_and_items(affected_entity_ids, &evicted_items);
    }

    /// Library membership changes affect both visible roots and derived item responses.
    pub async fn invalidate_library_membership(&self, authorization: &crate::AuthorizationCache) {
        authorization.invalidate_all_visible_library_ids().await;
        self.invalidate_media_read_cache().await;
    }

    pub async fn invalidate_media_read_cache(&self) {
        self.clear_local_media_read_cache();
    }

    pub async fn invalidate_user_media_read_cache(&self, user_id: Uuid) {
        self.invalidate_users_media_read_cache(&[user_id]).await;
    }

    pub async fn invalidate_users_media_read_cache(&self, user_ids: &[Uuid]) {
        let mut cache = self.local_item_cache_mut();
        for &id in user_ids {
            cache.invalidate_user(id);
        }
    }

    pub fn snapshot_resource_kind_epoch(&self) -> u64 {
        self.resource_kind_epoch.load(Ordering::Acquire)
    }

    pub fn cached_media_resource_kind(&self, id: i64) -> Option<MediaResourceKind> {
        self.media_resource_kinds.get(&id).map(|kind| *kind)
    }

    fn insert_media_resource_kind_locked(&self, id: i64, kind: MediaResourceKind) {
        if !self.media_resource_kinds.contains_key(&id)
            && self.media_resource_kinds.len() >= LOCAL_MEDIA_RESOURCE_KIND_CACHE_LIMIT
        {
            self.media_resource_kinds.clear();
        }
        self.media_resource_kinds.insert(id, kind);
    }

    pub fn cache_media_resource_kind_if_current(
        &self,
        id: i64,
        kind: MediaResourceKind,
        expected_epoch: u64,
    ) {
        let _guard = lock_unpoisoned(&self.resource_kind_publication);
        if self.resource_kind_epoch.load(Ordering::Acquire) == expected_epoch {
            self.insert_media_resource_kind_locked(id, kind);
        }
    }

    pub fn cache_media_resource_kind(&self, id: i64, kind: MediaResourceKind) {
        let _guard = lock_unpoisoned(&self.resource_kind_publication);
        self.insert_media_resource_kind_locked(id, kind);
    }

    pub fn clear_media_resource_kinds(&self) {
        let _guard = lock_unpoisoned(&self.resource_kind_publication);
        self.resource_kind_epoch.fetch_add(1, Ordering::AcqRel);
        self.media_resource_kinds.clear();
    }

    pub fn invalidate_media_resource_kind(&self, id: i64) {
        {
            let _guard = lock_unpoisoned(&self.resource_kind_publication);
            self.resource_kind_epoch.fetch_add(1, Ordering::AcqRel);
            self.media_resource_kinds.remove(&id);
        }
        let mut cache = self.local_item_cache_mut();
        self.advance_media_read_cache_epoch();
        self.advance_catalog_media_cache_epoch();
        cache.invalidate_entities_and_items(&[], &[id]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn media_epoch_and_scope_generations_are_shared_across_clones() {
        let state = MediaReadCache::new();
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
        state.invalidate_media_versions(&[]).await;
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
        state.invalidate_media_versions(&[42, 42, 999]).await;
        assert_eq!(reader.media_read_cache_epoch(), before + 1);
        assert_eq!(
            reader.user_media_read_cache_epoch(users[0]),
            (before + 1, 1)
        );
        assert!(!state.local_item_cache_mut().items.contains_key(&Some(999)));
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
        let state = MediaReadCache::new();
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
        assert_eq!(cache.items[&Some(1)].len(), 1);
    }

    #[tokio::test]
    async fn invalidation_removes_only_affected_keys_and_releases_capacity_immediately() {
        let state = MediaReadCache::new();
        state.set_item_detail_cache_limit(256);
        let user = Uuid::new_v4();
        let page = format!("show-episodes:{}:42:page", Uuid::new_v4());
        let detail = format!("item-detail:local:user:{user}:7");
        let folder = "tv-folder:42:true";
        let put = |id| {
            state.cache_item_detail_locally(
                format!("item-detail:shared:{id}"),
                serde_json::json!(id),
                Duration::from_secs(30),
            );
        };
        for key in [page.as_str(), detail.as_str(), folder] {
            state.cache_item_detail_locally(
                key.into(),
                serde_json::json!(1),
                Duration::from_secs(120),
            );
        }
        for id in 100..500 {
            put(id);
        }
        assert_eq!(state.local_item_cache_mut().entries.len(), 256);

        state.invalidate_user_media_read_cache(user).await;
        {
            let cache = state.local_item_cache_mut();
            assert_eq!(cache.entries.len(), 255);
            assert!(!cache.users.contains_key(&user));
            assert!(!cache.items.contains_key(&Some(7)));
            assert!(!cache.entries.contains_key(detail.as_str()));
            assert!(cache.entries.contains_key(page.as_str()));
        }
        // An unrelated version still invalidates pages, but not TV parents.
        state.invalidate_media_versions(&[999]).await;
        {
            let cache = state.local_item_cache_mut();
            assert_eq!(cache.entries.len(), 254);
            assert!(!cache.items.contains_key(&None));
            assert!(cache.users.is_empty());
            assert!(!cache.entries.contains_key(page.as_str()));
            assert!(cache.entries.contains_key(folder));
        }
        state.invalidate_media_versions(&[42]).await;
        for id in 502..600 {
            put(id);
        }
        let cache = state.local_item_cache_mut();
        assert_eq!(cache.bytes, 256 * 3);
        assert!(!cache.entries.contains_key(folder));
        assert_eq!(cache.entries.len(), 256);
        assert_eq!(cache.expiry.len(), 256);
    }

    #[tokio::test]
    async fn entity_and_delete_invalidation_evict_sibling_versions_and_episode_pages() {
        let state = MediaReadCache::new();
        let user_id = Uuid::new_v4();
        let entity_id = 500_i64;
        let primary_v = 501_i64;
        let sibling_v = 502_i64;
        let unrelated_v = 601_i64;
        let ttl = Duration::from_secs(120);

        let mk_detail = |item_id: i64, eid: i64, siblings: Vec<i64>| {
            Arc::new(SharedDetail {
                item_id,
                entity_id: eid,
                library_id: 10,
                content_id: eid,
                item_type: "Movie".into(),
                retry_probe: false,
                sibling_version_ids: siblings,
                dto: Default::default(),
                estimated_bytes: 128,
            })
        };

        state.insert_local_item_detail_cache(
            crate::detail::shared_item_detail_cache_key(primary_v),
            LocalItemDetailCacheValue::SharedDetail(mk_detail(
                primary_v,
                entity_id,
                vec![primary_v, sibling_v],
            )),
            None,
            ttl,
            None,
            None,
        );
        state.insert_local_item_detail_cache(
            crate::detail::shared_item_detail_cache_key(unrelated_v),
            LocalItemDetailCacheValue::SharedDetail(mk_detail(unrelated_v, 600, vec![unrelated_v])),
            None,
            ttl,
            None,
            None,
        );
        let user_primary_key = crate::detail::local_user_item_detail_cache_key(user_id, primary_v);
        let ep_page_key = format!("show-episodes:{user_id}:900:abc");
        let parent_series_v = 900_i64;
        let parent_folder_key = format!("tv-folder:{parent_series_v}:true");
        let parent_detail_key =
            crate::detail::local_user_item_detail_cache_key(user_id, parent_series_v);
        state.cache_media_resource_kind(sibling_v, MediaResourceKind::MediaVersion);
        state.cache_media_resource_kind(parent_series_v, MediaResourceKind::MediaVersion);
        state.cache_item_detail_response_locally(
            user_primary_key.clone(),
            Bytes::from_static(b"{}"),
            ttl,
        );
        state.cache_item_detail_response_locally(
            ep_page_key.clone(),
            Bytes::from_static(b"{}"),
            ttl,
        );
        state.cache_item_detail_response_locally(
            parent_folder_key.clone(),
            Bytes::from_static(b"{}"),
            ttl,
        );
        state.cache_item_detail_response_locally(
            parent_detail_key.clone(),
            Bytes::from_static(b"{}"),
            ttl,
        );

        // Probing or deleting only the sibling version must immediately evict
        // the primary version's shared detail, per-user detail, episode pages,
        // and surviving parent TV folder/detail caches without stripping the
        // surviving parent's resource-kind hint.
        state.invalidate_deleted_media(&[sibling_v], &[entity_id], &[parent_series_v]);
        assert!(state.cached_shared_detail(primary_v).is_none());
        assert!(
            state
                .cached_item_detail_response_locally(&user_primary_key)
                .is_none()
        );
        assert!(
            state
                .cached_item_detail_response_locally(&ep_page_key)
                .is_none()
        );
        assert!(
            state
                .cached_item_detail_response_locally(&parent_folder_key)
                .is_none()
        );
        assert!(
            state
                .cached_item_detail_response_locally(&parent_detail_key)
                .is_none()
        );
        assert!(state.cached_media_resource_kind(sibling_v).is_none());
        assert_eq!(
            state.cached_media_resource_kind(parent_series_v),
            Some(MediaResourceKind::MediaVersion)
        );
        assert!(state.cached_shared_detail(unrelated_v).is_some());
    }

    #[tokio::test]
    async fn replacing_shared_detail_and_scoped_user_entries_preserve_sibling_index() {
        let state = MediaReadCache::new();
        let user_id = Uuid::new_v4();
        let entity_id = 700_i64;
        let primary_v = 701_i64;
        let sibling_v = 702_i64;
        let ttl = Duration::from_secs(120);

        let mk_detail = || {
            Arc::new(SharedDetail {
                item_id: primary_v,
                entity_id,
                library_id: 10,
                content_id: entity_id,
                item_type: "Movie".into(),
                retry_probe: false,
                sibling_version_ids: vec![primary_v, sibling_v],
                dto: Default::default(),
                estimated_bytes: 128,
            })
        };

        // Insert then immediately replace the sole SharedDetail entry for `entity_id`.
        state.insert_local_item_detail_cache(
            crate::detail::shared_item_detail_cache_key(primary_v),
            LocalItemDetailCacheValue::SharedDetail(mk_detail()),
            None,
            ttl,
            None,
            None,
        );
        state.insert_local_item_detail_cache(
            crate::detail::shared_item_detail_cache_key(primary_v),
            LocalItemDetailCacheValue::SharedDetail(mk_detail()),
            None,
            ttl,
            None,
            None,
        );
        // Invalidating by sibling version ID alone must still find `entity_id`.
        state.invalidate_media_versions(&[sibling_v]).await;
        assert!(state.cached_shared_detail(primary_v).is_none());

        // Restricted or oversized-shared-detail path: NO SharedDetail is cached,
        // only a scoped per-user encoded response.
        let scoped_key = crate::detail::local_user_item_detail_cache_key(user_id, primary_v);
        let epoch = state.user_media_read_cache_epoch(user_id);
        let scope = DetailCacheScope {
            entity_id,
            sibling_version_ids: vec![primary_v, sibling_v],
        };
        state.cache_item_detail_response_locally_for_user_if_current_scoped(
            scoped_key.clone(),
            Bytes::from_static(b"{\"Id\":\"701\"}"),
            Some(&scope),
            ttl,
            epoch,
        );
        assert!(
            state
                .cached_item_detail_response_locally(&scoped_key)
                .is_some()
        );
        // Sibling version invalidation must evict the scoped per-user entry.
        state.invalidate_media_versions(&[sibling_v]).await;
        assert!(
            state
                .cached_item_detail_response_locally(&scoped_key)
                .is_none()
        );
    }

    #[tokio::test]
    async fn item_detail_cache_limit_and_scoped_invalidation_preserve_unrelated_items() {
        let state = MediaReadCache::new();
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

        state.invalidate_media_versions(&[item_a]).await;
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
        let state = MediaReadCache::new();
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

        // The probed episode is not the series itself.
        state.invalidate_media_versions(&[series_id + 1]).await;
        assert!(state.cached_item_detail_response_locally(&key_b).is_none());
        state.cache_item_detail_response_locally(
            key_b.clone(),
            bytes::Bytes::from_static(b"{}"),
            ttl,
        );

        // Global invalidation clears remaining users as well.
        state.invalidate_media_read_cache().await;
        assert!(state.cached_item_detail_response_locally(&key_b).is_none());
    }

    #[tokio::test]
    async fn catalog_media_cache_epoch_survives_user_playstate_but_advances_on_catalog_invalidation()
     {
        let state = MediaReadCache::new();
        let user_id = Uuid::new_v4();
        let start = state.catalog_media_cache_epoch();

        // User playstate and single-item detail invalidations must not churn
        // catalog-wide artwork metadata caches.
        state.invalidate_user_media_read_cache(user_id).await;
        state.invalidate_media_versions(&[42]).await;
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
        let state = MediaReadCache::new();
        state.set_item_detail_cache_limit(256);
        let user_id = Uuid::new_v4();
        let long_ttl = std::time::Duration::from_secs(120);
        let short_ttl = std::time::Duration::from_secs(30);

        let stale_epoch = state.media_read_cache_epoch();
        state.invalidate_media_versions(&[1]).await;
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
        state.invalidate_media_versions(&dead_ids).await;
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

    #[test]
    fn json_value_byte_estimation_tracks_nested_objects_and_arrays_without_formatting() {
        let small = serde_json::json!({"Primary": "abc"});
        let large = serde_json::json!({
            "Primary": "abc",
            "Logo": "def",
            "Backdrops": ["tag-1", "tag-2", "tag-3"],
            "Counts": [1, 2, true, false, null]
        });
        assert!(estimate_json_value_bytes(&small) >= 15);
        assert!(estimate_json_value_bytes(&large) > estimate_json_value_bytes(&small) + 40);
    }

    #[tokio::test]
    async fn resource_kind_epoch_rejects_stale_concurrent_backfill_after_delete_or_invalidation() {
        let state = MediaReadCache::new();
        let reader = state.clone();
        let deleted_id = 4242_i64;
        let surviving_id = 9999_i64;

        state.cache_media_resource_kind(deleted_id, MediaResourceKind::MediaVersion);
        state.cache_media_resource_kind(surviving_id, MediaResourceKind::Library);

        // Concurrent reader snapshots E0 before deletion invalidates `deleted_id` -> E1.
        let snapshot_ready = Arc::new(tokio::sync::Barrier::new(2));
        let invalidation_done = Arc::new(tokio::sync::Barrier::new(2));
        let ready_for_reader = Arc::clone(&snapshot_ready);
        let done_for_reader = Arc::clone(&invalidation_done);
        let reader_task = tokio::spawn(async move {
            let e0 = reader.snapshot_resource_kind_epoch();
            ready_for_reader.wait().await;
            done_for_reader.wait().await;
            reader.cache_media_resource_kind_if_current(
                deleted_id,
                MediaResourceKind::MediaVersion,
                e0,
            );
            e0
        });

        snapshot_ready.wait().await;
        let before = state.snapshot_resource_kind_epoch();
        state.invalidate_deleted_media(&[deleted_id], &[100], &[]);
        let e1 = state.snapshot_resource_kind_epoch();
        assert_eq!(e1, before + 1);
        invalidation_done.wait().await;

        let e0 = reader_task.await.expect("stale reader task completed");
        assert_eq!(e0, before);
        assert!(
            state.cached_media_resource_kind(deleted_id).is_none(),
            "stale reader holding E0 must never resurrect deleted ID after epoch advanced to E1"
        );
        assert_eq!(
            state.cached_media_resource_kind(surviving_id),
            Some(MediaResourceKind::Library)
        );

        // Fresh reader at E1 succeeds; subsequent single-ID, bulk, and local clears
        // each bump the epoch and reject stale backfills.
        state.cache_media_resource_kind_if_current(5001, MediaResourceKind::Person, e1);
        assert_eq!(
            state.cached_media_resource_kind(5001),
            Some(MediaResourceKind::Person)
        );

        let e_before_single = state.snapshot_resource_kind_epoch();
        state.invalidate_media_resource_kind(5001);
        assert_eq!(state.snapshot_resource_kind_epoch(), e_before_single + 1);
        state.cache_media_resource_kind_if_current(
            5001,
            MediaResourceKind::Person,
            e_before_single,
        );
        assert!(state.cached_media_resource_kind(5001).is_none());

        let e_before_clear = state.snapshot_resource_kind_epoch();
        state.clear_media_resource_kinds();
        assert_eq!(state.snapshot_resource_kind_epoch(), e_before_clear + 1);
        state.cache_media_resource_kind_if_current(
            surviving_id,
            MediaResourceKind::Library,
            e_before_clear,
        );
        assert!(state.cached_media_resource_kind(surviving_id).is_none());

        let e_before_local = state.snapshot_resource_kind_epoch();
        state.clear_local();
        assert_eq!(state.snapshot_resource_kind_epoch(), e_before_local + 1);
        state.cache_media_resource_kind_if_current(
            surviving_id,
            MediaResourceKind::Library,
            e_before_local,
        );
        assert!(state.cached_media_resource_kind(surviving_id).is_none());
    }
}
