use super::*;

#[derive(Clone)]
pub(crate) struct ImageState {
    pub(crate) remote: emby_app::artwork::remote::RemoteImages,
    rendered_image_memory_cache: Arc<RenderedImageMemoryCache>,
    image_dimension_cache: Arc<ImageDimensionCache>,
    image_target_cache: Arc<ImageTargetCache>,
    missing_image_target_cache: Arc<ImageTargetCache>,
    inflight_renders: Arc<DashMap<String, Arc<InflightRenderJob>>>,
    inflight_render_state_tx: watch::Sender<u64>,
    inflight_render_owner_semaphore: Arc<tokio::sync::Semaphore>,
    image_header_probe_semaphore: Arc<tokio::sync::Semaphore>,
    rendered_image_disk_write_semaphore: Arc<tokio::sync::Semaphore>,
    rendered_image_disk_write_queue_semaphore: Arc<tokio::sync::Semaphore>,
    rendered_image_disk_cache_budget: Arc<emby_app::workers::RenderedDiskCacheBudget>,
}
impl ImageState {
    pub fn new(remote: emby_app::artwork::remote::RemoteImages) -> Self {
        let rendered_image_disk_cache_budget = Arc::clone(remote.rendered_disk_budget());
        Self {
            remote,
            rendered_image_memory_cache: Arc::new(RenderedImageMemoryCache::new(
                rendered_image_memory_cache_bytes(),
                MAX_RENDERED_IMAGE_MEM_ENTRY_BYTES,
            )),
            image_dimension_cache: Arc::new(ImageDimensionCache::new(
                DEFAULT_IMAGE_DIMENSION_CACHE_LIMIT,
            )),
            image_target_cache: Arc::new(ImageTargetCache::new(
                DEFAULT_IMAGE_TARGET_CACHE_LIMIT,
                IMAGE_TARGET_CACHE_TTL,
            )),
            missing_image_target_cache: Arc::new(ImageTargetCache::new(
                DEFAULT_MISSING_IMAGE_TARGET_CACHE_LIMIT,
                MISSING_IMAGE_TARGET_CACHE_TTL,
            )),
            inflight_renders: Arc::new(DashMap::new()),
            inflight_render_state_tx: watch::channel(0).0,
            inflight_render_owner_semaphore: Arc::new(tokio::sync::Semaphore::new(
                MAX_INFLIGHT_RENDERS,
            )),
            image_header_probe_semaphore: Arc::new(tokio::sync::Semaphore::new(
                IMAGE_HEADER_PROBE_CONCURRENCY,
            )),
            rendered_image_disk_write_semaphore: Arc::new(tokio::sync::Semaphore::new(
                RENDERED_IMAGE_DISK_WRITE_CONCURRENCY,
            )),
            rendered_image_disk_write_queue_semaphore: Arc::new(tokio::sync::Semaphore::new(
                RENDERED_IMAGE_DISK_WRITE_QUEUE_LIMIT,
            )),
            rendered_image_disk_cache_budget,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CachedRenderedImage {
    pub(crate) bytes: bytes::Bytes,
    pub(crate) mime: &'static str,
}

#[derive(Debug, Clone)]
pub(crate) enum SharedRenderError {
    NotFound {
        source_path: Option<std::path::PathBuf>,
    },
    InvalidData(String),
    Unavailable {
        kind: std::io::ErrorKind,
        message: String,
    },
    Overloaded(String),
    Failed(String),
}

pub(crate) struct RenderedImageMemoryCache {
    max_bytes: usize,
    max_entry_bytes: usize,
    lru: StdMutex<RenderedImageLru>,
}

/// Occupied slots form a doubly linked list from most to least recently used.
/// Only eviction frees a slot, so promotion never changes the index.
#[derive(Default)]
struct RenderedImageLru {
    nodes: Vec<Option<LruNode>>,
    free_slots: Vec<usize>,
    index: HashMap<String, usize>,
    head: Option<usize>,
    tail: Option<usize>,
    current_bytes: usize,
}

struct LruNode {
    key: String,
    value: CachedRenderedImage,
    prev: Option<usize>,
    next: Option<usize>,
}

impl RenderedImageLru {
    fn detach(&mut self, slot: usize) -> Option<LruNode> {
        let node = self.nodes[slot].take()?;
        if let Some(prev) = node.prev.and_then(|i| self.nodes[i].as_mut()) {
            prev.next = node.next;
        } else {
            self.head = node.next;
        }
        if let Some(next) = node.next.and_then(|i| self.nodes[i].as_mut()) {
            next.prev = node.prev;
        } else {
            self.tail = node.prev;
        }
        Some(node)
    }

    fn push_front(&mut self, slot: usize, key: String, value: CachedRenderedImage) {
        if let Some(head) = self.head.and_then(|i| self.nodes[i].as_mut()) {
            head.prev = Some(slot);
        } else {
            self.tail = Some(slot);
        }
        self.nodes[slot] = Some(LruNode {
            key,
            value,
            prev: None,
            next: self.head,
        });
        self.head = Some(slot);
    }

    fn allocate_slot(&mut self, key: &str) -> usize {
        let slot = self.free_slots.pop().unwrap_or_else(|| {
            self.nodes.push(None);
            self.nodes.len() - 1
        });
        self.index.insert(key.to_owned(), slot);
        slot
    }

    fn pop_back(&mut self) -> Option<LruNode> {
        let slot = self.tail?;
        let node = self.detach(slot)?;
        self.index.remove(&node.key);
        self.free_slots.push(slot);
        Some(node)
    }
}

impl RenderedImageMemoryCache {
    pub(crate) fn new(max_bytes: usize, max_entry_bytes: usize) -> Self {
        Self {
            max_bytes,
            max_entry_bytes,
            lru: StdMutex::default(),
        }
    }

    pub(crate) fn get(&self, key: &str) -> Option<CachedRenderedImage> {
        if self.max_bytes == 0 {
            return None;
        }
        let mut lru = lock_unpoisoned(&self.lru);
        let slot = *lru.index.get(key)?;
        if lru.head != Some(slot) {
            let node = lru.detach(slot)?;
            lru.push_front(slot, node.key, node.value);
        }
        Some(lru.nodes[slot].as_ref()?.value.clone())
    }

    pub(crate) fn insert(&self, key: String, value: CachedRenderedImage) -> bool {
        let size = value.bytes.len();
        if self.max_bytes == 0 || size > self.max_entry_bytes || size > self.max_bytes {
            return false;
        }
        let mut lru = lock_unpoisoned(&self.lru);
        let slot = if let Some(&slot) = lru.index.get(&key) {
            let Some(previous) = lru.detach(slot) else {
                return false;
            };
            lru.current_bytes -= previous.value.bytes.len();
            slot
        } else {
            lru.allocate_slot(&key)
        };
        lru.push_front(slot, key, value);
        lru.current_bytes += size;

        while lru.current_bytes > self.max_bytes
            && let Some(evicted) = lru.pop_back()
        {
            lru.current_bytes -= evicted.value.bytes.len();
        }
        true
    }

    #[cfg(test)]
    pub(crate) fn current_bytes(&self) -> usize {
        lock_unpoisoned(&self.lru).current_bytes
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        lock_unpoisoned(&self.lru).index.len()
    }
}

pub(crate) struct ImageDimensionCache {
    max_entries: usize,
    inner: StdMutex<ImageDimensions>,
}

#[derive(Default)]
struct ImageDimensions {
    entries: HashMap<String, (u32, u32)>,
    order: VecDeque<String>,
}

impl ImageDimensionCache {
    pub(crate) fn new(max_entries: usize) -> Self {
        Self {
            max_entries,
            inner: StdMutex::default(),
        }
    }

    pub(crate) fn get(&self, source_tag: &str) -> Option<(u32, u32)> {
        lock_unpoisoned(&self.inner)
            .entries
            .get(source_tag)
            .copied()
    }

    pub(crate) fn insert(&self, source_tag: String, dimensions: (u32, u32)) {
        if self.max_entries == 0 {
            return;
        }
        let mut cache = lock_unpoisoned(&self.inner);
        if let Some(existing) = cache.entries.get_mut(&source_tag) {
            *existing = dimensions;
            return;
        }
        if cache.entries.len() == self.max_entries
            && let Some(oldest) = cache.order.pop_front()
        {
            cache.entries.remove(&oldest);
        }
        cache.order.push_back(source_tag.clone());
        cache.entries.insert(source_tag, dimensions);
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        lock_unpoisoned(&self.inner).entries.len()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ImageTargetCacheKey {
    item_id: i64,
    image_type: Cow<'static, str>,
    index: i32,
}

impl ImageTargetCacheKey {
    fn new(item_id: i64, image_type: &str, index: i32) -> Self {
        let image_type = match image_type {
            "Primary" => Cow::Borrowed("Primary"),
            "Backdrop" => Cow::Borrowed("Backdrop"),
            "Logo" => Cow::Borrowed("Logo"),
            "Thumb" => Cow::Borrowed("Thumb"),
            "Banner" => Cow::Borrowed("Banner"),
            "Art" => Cow::Borrowed("Art"),
            "Disc" => Cow::Borrowed("Disc"),
            "Box" => Cow::Borrowed("Box"),
            "BoxRear" => Cow::Borrowed("BoxRear"),
            "Menu" => Cow::Borrowed("Menu"),
            "Chapter" => Cow::Borrowed("Chapter"),
            "Screenshot" => Cow::Borrowed("Screenshot"),
            "Profile" => Cow::Borrowed("Profile"),
            other => Cow::Owned(other.to_owned()),
        };
        Self {
            item_id,
            image_type,
            index,
        }
    }
}

struct ImageTargetCacheEntry {
    target: Arc<MediaVersionImageTarget>,
    expires_at: Instant,
    generation: u64,
}

#[derive(Default)]
struct ImageTargetCacheState {
    epoch: u64,
    next_generation: u64,
    entries: HashMap<ImageTargetCacheKey, ImageTargetCacheEntry>,
    order: VecDeque<(ImageTargetCacheKey, u64)>,
}

/// Bounded, read-mostly in-process cache of `MediaVersionImageTarget` metadata.
/// Keeps thumbnail/poster wall bursts completely off PostgreSQL while honoring
/// immediate catalog-wide epoch invalidation and a short TTL.
pub(crate) struct ImageTargetCache {
    max_entries: usize,
    ttl: Duration,
    inner: StdRwLock<ImageTargetCacheState>,
}

impl ImageTargetCache {
    pub(crate) fn new(max_entries: usize, ttl: Duration) -> Self {
        Self {
            max_entries,
            ttl,
            inner: StdRwLock::default(),
        }
    }

    pub(crate) fn get(
        &self,
        item_id: i64,
        image_type: &str,
        index: i32,
        epoch: u64,
    ) -> Option<Arc<MediaVersionImageTarget>> {
        self.get_at(item_id, image_type, index, epoch, Instant::now())
    }

    pub(super) fn get_at(
        &self,
        item_id: i64,
        image_type: &str,
        index: i32,
        epoch: u64,
        now: Instant,
    ) -> Option<Arc<MediaVersionImageTarget>> {
        let key = ImageTargetCacheKey::new(item_id, image_type, index);
        let cache = self.inner.read().unwrap_or_else(|e| e.into_inner());
        if cache.epoch != epoch {
            return None;
        }
        let entry = cache.entries.get(&key)?;
        (entry.expires_at > now).then(|| Arc::clone(&entry.target))
    }

    pub(crate) fn insert(
        &self,
        item_id: i64,
        image_type: &str,
        index: i32,
        target: Arc<MediaVersionImageTarget>,
        epoch: u64,
    ) {
        self.insert_at(item_id, image_type, index, target, epoch, Instant::now());
    }

    pub(super) fn insert_at(
        &self,
        item_id: i64,
        image_type: &str,
        index: i32,
        target: Arc<MediaVersionImageTarget>,
        epoch: u64,
        now: Instant,
    ) {
        if self.max_entries == 0 {
            return;
        }
        let key = ImageTargetCacheKey::new(item_id, image_type, index);
        let mut cache = self.inner.write().unwrap_or_else(|e| e.into_inner());
        if epoch < cache.epoch {
            return;
        }
        if epoch > cache.epoch {
            cache.entries.clear();
            cache.order.clear();
            cache.epoch = epoch;
        }
        cache.next_generation = cache.next_generation.wrapping_add(1);
        let generation = cache.next_generation;
        let expires_at = now + self.ttl;
        if let Some(existing) = cache.entries.get_mut(&key) {
            existing.target = target;
            existing.expires_at = expires_at;
            existing.generation = generation;
            cache.order.push_back((key, generation));
            Self::compact_order_if_needed(&mut cache, self.max_entries);
            return;
        }
        while cache.entries.len() >= self.max_entries {
            let Some((oldest_key, oldest_gen)) = cache.order.pop_front() else {
                cache.entries.clear();
                break;
            };
            if cache
                .entries
                .get(&oldest_key)
                .is_some_and(|entry| entry.generation == oldest_gen)
            {
                cache.entries.remove(&oldest_key);
            }
        }
        cache.order.push_back((key.clone(), generation));
        cache.entries.insert(
            key,
            ImageTargetCacheEntry {
                target,
                expires_at,
                generation,
            },
        );
        Self::compact_order_if_needed(&mut cache, self.max_entries);
    }

    fn compact_order_if_needed(cache: &mut ImageTargetCacheState, max_entries: usize) {
        if cache.order.len() > max_entries.saturating_mul(2) {
            let ImageTargetCacheState { entries, order, .. } = cache;
            order.retain(|(queued_key, queued_gen)| {
                entries
                    .get(queued_key)
                    .is_some_and(|entry| entry.generation == *queued_gen)
            });
        }
    }

    pub(crate) fn evict(&self, item_id: i64, image_type: &str, index: i32) {
        let key = ImageTargetCacheKey::new(item_id, image_type, index);
        let mut cache = self.inner.write().unwrap_or_else(|e| e.into_inner());
        cache.entries.remove(&key);
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.inner
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .len()
    }
}

enum InflightPhase {
    Queued { waiters: usize },
    Running,
    CancelledBeforeStart,
    Succeeded,
    Failed,
}

struct InflightJobState {
    phase: InflightPhase,
    persist_to_disk: bool,
}

fn bump_inflight_generation(state_tx: &watch::Sender<u64>) {
    state_tx.send_modify(|generation| *generation = generation.wrapping_add(1));
}

pub(crate) struct InflightRenderJob {
    state: StdMutex<InflightJobState>,
    state_tx: watch::Sender<u64>,
    cancel_notify: tokio::sync::Notify,
    result_tx: watch::Sender<Option<Result<CachedRenderedImage, SharedRenderError>>>,
}

impl InflightRenderJob {
    fn new(persist_to_disk: bool, state_tx: watch::Sender<u64>) -> Self {
        Self {
            state: StdMutex::new(InflightJobState {
                phase: InflightPhase::Queued { waiters: 1 },
                persist_to_disk,
            }),
            state_tx,
            cancel_notify: tokio::sync::Notify::new(),
            result_tx: watch::channel(None).0,
        }
    }

    fn try_join(&self, allow_disk_write: bool) -> bool {
        let mut state = lock_unpoisoned(&self.state);
        match &mut state.phase {
            InflightPhase::Queued { waiters } => {
                *waiters += 1;
                state.persist_to_disk |= allow_disk_write;
                true
            }
            InflightPhase::Running => {
                state.persist_to_disk |= allow_disk_write;
                true
            }
            InflightPhase::Succeeded => true,
            // A retry can arrive before the failed task drops its entry guard.
            InflightPhase::CancelledBeforeStart | InflightPhase::Failed => false,
        }
    }

    pub(crate) async fn wait_until_cancelled(&self) {
        // Register before checking the phase so notify_waiters cannot race the await.
        let notified = self.cancel_notify.notified();
        if matches!(
            lock_unpoisoned(&self.state).phase,
            InflightPhase::CancelledBeforeStart
        ) {
            return;
        }
        notified.await;
    }

    pub(crate) fn begin_running(&self) -> bool {
        {
            let mut state = lock_unpoisoned(&self.state);
            if !matches!(state.phase, InflightPhase::Queued { .. }) {
                return false;
            }
            state.phase = InflightPhase::Running;
        }
        bump_inflight_generation(&self.state_tx);
        true
    }

    /// Publishes the render outcome and atomically returns whether at least one
    /// authorized (non-anonymous) participant permitted disk-cache persistence.
    pub(crate) fn finish(&self, outcome: Result<CachedRenderedImage, SharedRenderError>) -> bool {
        let mut state = lock_unpoisoned(&self.state);
        if !matches!(
            state.phase,
            InflightPhase::Queued { .. } | InflightPhase::Running
        ) {
            return false;
        }
        let should_persist = outcome.is_ok() && state.persist_to_disk;
        state.phase = if outcome.is_ok() {
            InflightPhase::Succeeded
        } else {
            InflightPhase::Failed
        };
        self.result_tx.send_replace(Some(outcome));
        should_persist
    }

    pub(crate) async fn wait_result(&self) -> Result<CachedRenderedImage, SharedRenderError> {
        let mut rx = self.result_tx.subscribe();
        rx.wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|result| (*result).clone())
            .unwrap_or_else(|| {
                Err(SharedRenderError::Failed(
                    "Image render task stopped".into(),
                ))
            })
    }
}

/// Each HTTP request owns a waiter. Losing the last waiter cancels only queued jobs.
pub(crate) struct InflightWaiterGuard {
    key: String,
    job: Arc<InflightRenderJob>,
    map: Arc<DashMap<String, Arc<InflightRenderJob>>>,
}

impl Drop for InflightWaiterGuard {
    fn drop(&mut self) {
        let cancelled_all = {
            let mut state = lock_unpoisoned(&self.job.state);
            let InflightPhase::Queued { waiters } = &mut state.phase else {
                return;
            };
            *waiters -= 1;
            if *waiters == 0 {
                state.phase = InflightPhase::CancelledBeforeStart;
                true
            } else {
                false
            }
        };
        if cancelled_all {
            self.map
                .remove_if(&self.key, |_, existing| Arc::ptr_eq(existing, &self.job));
            self.job.cancel_notify.notify_waiters();
        }
        bump_inflight_generation(&self.job.state_tx);
    }
}

/// The render task owns the entry through publication and the disk write.
pub(crate) struct InflightEntryGuard {
    key: String,
    job: Arc<InflightRenderJob>,
    map: Arc<DashMap<String, Arc<InflightRenderJob>>>,
    _owner_permit: Option<tokio::sync::OwnedSemaphorePermit>,
}

impl Drop for InflightEntryGuard {
    fn drop(&mut self) {
        self.map
            .remove_if(&self.key, |_, existing| Arc::ptr_eq(existing, &self.job));
        {
            let mut state = lock_unpoisoned(&self.job.state);
            if matches!(
                state.phase,
                InflightPhase::Queued { .. } | InflightPhase::Running
            ) {
                state.phase = InflightPhase::Failed;
                let error = SharedRenderError::Failed("Image render task aborted".into());
                self.job.result_tx.send_replace(Some(Err(error)));
            }
        }
        bump_inflight_generation(&self.job.state_tx);
    }
}

pub(crate) enum InflightRenderJoin {
    Leader {
        job: Arc<InflightRenderJob>,
        waiter: InflightWaiterGuard,
        entry: InflightEntryGuard,
    },
    Follower {
        job: Arc<InflightRenderJob>,
        waiter: InflightWaiterGuard,
    },
}

impl InflightRenderJoin {
    #[cfg(test)]
    pub(super) fn join_or_start(
        map: &Arc<DashMap<String, Arc<InflightRenderJob>>>,
        key: String,
    ) -> Self {
        let owners = Arc::new(tokio::sync::Semaphore::new(1));
        let state_tx = watch::channel(0).0;
        let Ok(join) = Self::join_or_start_bounded(map, &owners, &state_tx, key, true) else {
            unreachable!("fresh single-permit semaphore cannot be exhausted");
        };
        join
    }

    pub(super) fn join_or_start_bounded(
        map: &Arc<DashMap<String, Arc<InflightRenderJob>>>,
        owners: &Arc<tokio::sync::Semaphore>,
        state_tx: &watch::Sender<u64>,
        key: String,
        allow_disk_write: bool,
    ) -> Result<Self, SharedRenderError> {
        let (job, entry) = loop {
            // Release the shard before taking the phase lock, even on a cancelled job.
            let job = match map.entry(key.clone()) {
                Entry::Vacant(vacant) => {
                    let Ok(owner_permit) = owners.clone().try_acquire_owned() else {
                        return Err(SharedRenderError::Overloaded(
                            "Too many concurrent image renders".into(),
                        ));
                    };
                    let job = Arc::new(InflightRenderJob::new(allow_disk_write, state_tx.clone()));
                    vacant.insert(Arc::clone(&job));
                    let entry = InflightEntryGuard {
                        key: key.clone(),
                        job: Arc::clone(&job),
                        map: Arc::clone(map),
                        _owner_permit: Some(owner_permit),
                    };
                    break (job, Some(entry));
                }
                Entry::Occupied(occupied) => Arc::clone(occupied.get()),
            };
            if job.try_join(allow_disk_write) {
                break (job, None);
            }
            // Cancellation or failure may still be removing this job.
            map.remove_if(&key, |_, existing| Arc::ptr_eq(existing, &job));
        };
        let waiter = InflightWaiterGuard {
            key,
            job: Arc::clone(&job),
            map: Arc::clone(map),
        };
        bump_inflight_generation(state_tx);
        Ok(match entry {
            Some(entry) => Self::Leader { job, waiter, entry },
            None => Self::Follower { job, waiter },
        })
    }
}

#[derive(Clone)]
pub(crate) struct ArtworkRoutes {
    pub(crate) assets: emby_app::artwork::assets::Artwork,
    pub(crate) images: Arc<ImageState>,
    pub(crate) browse: emby_app::browse::Browse,
}
impl axum::extract::FromRef<ArtworkRoutes> for emby_app::browse::Browse {
    fn from_ref(state: &ArtworkRoutes) -> Self {
        state.browse.clone()
    }
}
impl ArtworkRoutes {
    pub fn new(
        assets: emby_app::artwork::assets::Artwork,
        browse: emby_app::browse::Browse,
    ) -> Self {
        Self {
            images: Arc::new(ImageState::new(assets.remote.clone())),
            assets,
            browse,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_rendered_image_memory_cache_budget(mut self, max_bytes: usize) -> Self {
        Arc::make_mut(&mut self.images).rendered_image_memory_cache = Arc::new(
            RenderedImageMemoryCache::new(max_bytes, MAX_RENDERED_IMAGE_MEM_ENTRY_BYTES),
        );
        self
    }

    #[cfg(test)]
    pub(crate) fn with_rendered_image_disk_cache_budget(mut self, max_bytes: u64) -> Self {
        Arc::make_mut(&mut self.images).rendered_image_disk_cache_budget =
            Arc::new(emby_app::workers::RenderedDiskCacheBudget::new(max_bytes));
        self
    }

    #[cfg(test)]
    pub(crate) fn with_max_inflight_renders(mut self, max_owners: usize) -> Self {
        Arc::make_mut(&mut self.images).inflight_render_owner_semaphore =
            Arc::new(tokio::sync::Semaphore::new(max_owners));
        self
    }

    #[cfg(test)]
    pub(crate) fn with_image_header_probe_concurrency(mut self, max_concurrent: usize) -> Self {
        Arc::make_mut(&mut self.images).image_header_probe_semaphore =
            Arc::new(tokio::sync::Semaphore::new(max_concurrent));
        self
    }

    #[cfg(test)]
    pub(crate) fn available_image_header_probe_permits(&self) -> usize {
        self.images.image_header_probe_semaphore.available_permits()
    }

    #[cfg(test)]
    pub(crate) fn with_image_target_cache_limits(
        mut self,
        hot_limit: usize,
        missing_limit: usize,
    ) -> Self {
        let images = Arc::make_mut(&mut self.images);
        images.image_target_cache =
            Arc::new(ImageTargetCache::new(hot_limit, IMAGE_TARGET_CACHE_TTL));
        images.missing_image_target_cache = Arc::new(ImageTargetCache::new(
            missing_limit,
            MISSING_IMAGE_TARGET_CACHE_TTL,
        ));
        self
    }

    pub(crate) fn get_cached_rendered_image(
        &self,
        canonical_key: &str,
    ) -> Option<CachedRenderedImage> {
        self.images.rendered_image_memory_cache.get(canonical_key)
    }

    pub(crate) fn insert_cached_rendered_image(
        &self,
        canonical_key: String,
        image: CachedRenderedImage,
    ) -> bool {
        self.images
            .rendered_image_memory_cache
            .insert(canonical_key, image)
    }

    pub(crate) fn cached_image_dimensions(&self, source_tag: &str) -> Option<(u32, u32)> {
        self.images.image_dimension_cache.get(source_tag)
    }

    pub(crate) fn cache_image_dimensions(&self, source_tag: String, dimensions: (u32, u32)) {
        self.images
            .image_dimension_cache
            .insert(source_tag, dimensions);
    }

    pub(crate) fn cached_media_version_image_target(
        &self,
        item_id: i64,
        image_type: &str,
        index: i32,
        epoch: u64,
    ) -> Option<Arc<MediaVersionImageTarget>> {
        self.images
            .image_target_cache
            .get(item_id, image_type, index, epoch)
            .or_else(|| {
                self.images
                    .missing_image_target_cache
                    .get(item_id, image_type, index, epoch)
            })
    }

    pub(crate) fn cache_media_version_image_target(
        &self,
        item_id: i64,
        image_type: &str,
        index: i32,
        target: Arc<MediaVersionImageTarget>,
        epoch: u64,
    ) {
        if target.image.is_some() {
            self.images
                .missing_image_target_cache
                .evict(item_id, image_type, index);
            self.images
                .image_target_cache
                .insert(item_id, image_type, index, target, epoch);
        } else {
            // Isolate missing-image and metadata-only targets (e.g. arbitrary
            // Backdrop index probes or Chapter ACL checks) from the hot target
            // cache so they can never evict valid artwork entries.
            self.images
                .missing_image_target_cache
                .insert(item_id, image_type, index, target, epoch);
        }
    }

    pub(crate) fn evict_cached_media_version_image_target(
        &self,
        item_id: i64,
        image_type: &str,
        index: i32,
    ) {
        self.images
            .image_target_cache
            .evict(item_id, image_type, index);
        self.images
            .missing_image_target_cache
            .evict(item_id, image_type, index);
    }

    #[cfg(test)]
    pub(crate) fn hot_image_target_cache_len(&self) -> usize {
        self.images.image_target_cache.len()
    }

    #[cfg(test)]
    pub(crate) fn missing_image_target_cache_len(&self) -> usize {
        self.images.missing_image_target_cache.len()
    }

    pub(crate) fn join_or_start_inflight_render(
        &self,
        canonical_key: String,
        allow_disk_write: bool,
    ) -> Result<InflightRenderJoin, SharedRenderError> {
        InflightRenderJoin::join_or_start_bounded(
            &self.images.inflight_renders,
            &self.images.inflight_render_owner_semaphore,
            &self.images.inflight_render_state_tx,
            canonical_key,
            allow_disk_write,
        )
    }

    #[cfg(test)]
    pub(crate) fn subscribe_inflight_render_state(&self) -> watch::Receiver<u64> {
        self.images.inflight_render_state_tx.subscribe()
    }

    #[cfg(test)]
    pub(crate) async fn wait_for_inflight_queued_waiters(
        &self,
        key: &str,
        expected: Option<usize>,
    ) {
        let mut rx = self.subscribe_inflight_render_state();
        let _ = rx
            .wait_for(|_| self.inflight_render_queued_waiters(key) == expected)
            .await;
    }

    #[cfg(test)]
    pub(crate) fn inflight_render_queued_waiters(&self, key: &str) -> Option<usize> {
        let job = self.images.inflight_renders.get(key)?.clone();
        Some(match lock_unpoisoned(&job.state).phase {
            InflightPhase::Queued { waiters } => waiters,
            _ => 0,
        })
    }

    /// Read stored image header dimensions on a blocking worker while holding an
    /// owned header-probe permit inside the blocking closure so cancelling the
    /// async request cannot release the permit before the reader actually exits.
    pub(crate) async fn read_image_dimensions(
        &self,
        path: std::path::PathBuf,
        roots: Vec<std::path::PathBuf>,
    ) -> Result<(u32, u32), image::ImageError> {
        let permit = self
            .images
            .image_header_probe_semaphore
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    "Image header probe limiter closed",
                )
            })?;
        emby_app::artwork::assets::read_dimensions(path, roots, permit).await
    }

    #[cfg(test)]
    pub(crate) async fn acquire_image_header_probe_permit(
        &self,
    ) -> Option<tokio::sync::OwnedSemaphorePermit> {
        self.images
            .image_header_probe_semaphore
            .clone()
            .acquire_owned()
            .await
            .ok()
    }

    pub(crate) fn rendered_image_disk_cache_budget(
        &self,
    ) -> &Arc<emby_app::workers::RenderedDiskCacheBudget> {
        &self.images.rendered_image_disk_cache_budget
    }

    pub(crate) fn try_acquire_rendered_image_disk_write_queue_permit(
        &self,
    ) -> Option<tokio::sync::OwnedSemaphorePermit> {
        self.images
            .rendered_image_disk_write_queue_semaphore
            .clone()
            .try_acquire_owned()
            .ok()
    }

    pub(crate) async fn acquire_rendered_image_disk_write_permit(
        &self,
    ) -> Option<tokio::sync::OwnedSemaphorePermit> {
        self.images
            .rendered_image_disk_write_semaphore
            .clone()
            .acquire_owned()
            .await
            .ok()
    }

    #[cfg(test)]
    pub fn set_image_render_concurrency(&self, limit: usize) {
        self.images.remote.set_image_render_concurrency(limit)
    }
}
