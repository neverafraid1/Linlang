//! Playback prefetch service: warms head + tail on playback start, next video
//! file head at >= 90% progress, and cancels/closes cloud readers when the last
//! active playback instance stops.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;
use tokio::time::Instant;

use crate::{
    client::CloudDriveClient,
    config::CloudDriveConfig,
    grpc_web::GrpcWebError,
    models::PrefetchStatusDto,
    path::PathFormat,
    proto::{ByteRange, PrefetchFileRangesRequest},
};

/// Tail window — enough for MKV cues / a trailing MP4 moov atom (matches official plugin).
pub const TAIL_BYTES: u64 = 4 * 1024 * 1024;
/// Hints expire on their own so a crashed player cannot pin them forever (matches official plugin).
pub const HINT_TTL_SECONDS: u32 = 3600;
pub const NEXT_FILE_THRESHOLD: f64 = 0.90;
/// Client-direct opt-out TTL (matches official plugin).
pub const DIRECT_TTL: Duration = Duration::from_secs(12 * 3600);
pub const STALE_SESSION_TTL: Duration = Duration::from_secs(2 * 3600);
const INTERRUPTED_SWEEP_RETRY_DELAY: Duration = Duration::from_secs(60);
const MAX_RECENT_ENTRIES: usize = 20;
const MAX_RECENT_ENTRY_BYTES: usize = 512;
pub const MAX_DIRECT_PATH_BYTES: usize = 4096;
pub const MAX_DIRECT_ENTRIES_PER_SESSION: usize = 64;
pub const MAX_DIRECT_ENTRIES_GLOBAL: usize = 4096;
pub const MAX_PLAY_SESSION_ID_BYTES: usize = 128;
pub const MAX_INSTANCES_PER_SESSION: usize = 64;
pub const MAX_INSTANCES_GLOBAL: usize = 4096;
pub const MAX_CONCURRENT_PREFETCH_RPCS: usize = 32;
const MAX_PREFETCH_ATTEMPTS: u8 = 3;
const MAX_VIDEO_SIBLINGS_SCAN: usize = 50_000;

fn truncate_recent_entry(entry: &str) -> String {
    if entry.len() <= MAX_RECENT_ENTRY_BYTES {
        return entry.to_owned();
    }
    let mut end = MAX_RECENT_ENTRY_BYTES.saturating_sub(3);
    while end > 0 && !entry.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &entry[..end])
}

const VIDEO_EXTENSIONS: &[&str] = &[
    "mp4", "m4v", "mkv", "avi", "wmv", "mov", "flv", "f4v", "ts", "m2ts", "mts", "mpg", "mpeg",
    "m2v", "vob", "divx", "xvid", "rm", "rmvb", "3gp", "3g2", "ogv", "webm", "asf", "iso", "img",
];

fn is_video_filename(name: &str) -> bool {
    let Some((_, ext)) = name.rsplit_once('.') else {
        return false;
    };
    VIDEO_EXTENSIONS
        .iter()
        .any(|candidate| ext.eq_ignore_ascii_case(candidate))
}

/// Natural case-insensitive filename comparison so `S01E9.mkv` sorts before `S01E10.mkv`.
fn natural_cmp(a: &str, b: &str) -> Ordering {
    let a = a.as_bytes();
    let b = b.as_bytes();
    let (mut i, mut j) = (0usize, 0usize);

    while i < a.len() && j < b.len() {
        if a[i].is_ascii_digit() && b[j].is_ascii_digit() {
            let a_start = i;
            while i < a.len() && a[i].is_ascii_digit() {
                i += 1;
            }
            let b_start = j;
            while j < b.len() && b[j].is_ascii_digit() {
                j += 1;
            }
            let a_num = &a[a_start..i];
            let b_num = &b[b_start..j];
            let a_trimmed = trim_leading_zeros(a_num);
            let b_trimmed = trim_leading_zeros(b_num);
            let ord = a_trimmed
                .len()
                .cmp(&b_trimmed.len())
                .then_with(|| a_trimmed.cmp(b_trimmed))
                .then_with(|| a_num.len().cmp(&b_num.len()));
            if ord != Ordering::Equal {
                return ord;
            }
        } else {
            let ca = a[i].to_ascii_lowercase();
            let cb = b[j].to_ascii_lowercase();
            if ca != cb {
                return ca.cmp(&cb);
            }
            i += 1;
            j += 1;
        }
    }

    a.len().cmp(&b.len())
}

fn trim_leading_zeros(digits: &[u8]) -> &[u8] {
    let first_non_zero = digits
        .iter()
        .position(|&b| b != b'0')
        .unwrap_or(digits.len().saturating_sub(1));
    &digits[first_non_zero..]
}

#[derive(Default)]
struct NextVideo {
    scanned: usize,
    matched_current: bool,
    next: Option<String>,
}

impl NextVideo {
    fn consider(&mut self, current: &str, name: String, directory: bool) {
        if self.scanned >= MAX_VIDEO_SIBLINGS_SCAN
            || directory
            || name.contains(['/', '\\'])
            || !is_video_filename(&name)
        {
            return;
        }
        self.scanned += 1;
        match natural_cmp(&name, current) {
            Ordering::Equal => self.matched_current = true,
            Ordering::Greater
                if self
                    .next
                    .as_ref()
                    .is_none_or(|n| natural_cmp(&name, n).is_lt()) =>
            {
                self.next = Some(name);
            }
            _ => {}
        }
    }

    fn selected(self) -> Option<String> {
        self.next.filter(|_| self.matched_current)
    }
}

async fn next_video_path(
    client: &CloudDriveClient,
    path: &str,
) -> Result<Option<String>, GrpcWebError> {
    let Some((parent, current)) = path.rsplit_once('/').filter(|(_, name)| !name.is_empty()) else {
        return Ok(None);
    };
    let parent = if parent.is_empty() { "/" } else { parent };
    let mut selector = NextVideo::default();
    client
        .stream_sub_files(parent, false, |file| {
            selector.consider(current, file.name, file.is_directory);
            Ok(())
        })
        .await?;
    Ok(selector
        .selected()
        .map(|name| format!("{}/{name}", parent.trim_end_matches('/'))))
}

fn head_bytes(cfg: &CloudDriveConfig) -> u64 {
    u64::try_from(cfg.prefetch_head_megabytes.max(1)).unwrap_or(1) * 1024 * 1024
}

fn build_start_ranges(size: i64, head: u64) -> Vec<ByteRange> {
    if size <= 0 {
        return vec![ByteRange {
            start: 0,
            length: head,
        }];
    }
    let total = size as u64;
    let first_len = head.min(total);
    let mut ranges = vec![ByteRange {
        start: 0,
        length: first_len,
    }];
    if total > head.saturating_add(TAIL_BYTES) {
        ranges.push(ByteRange {
            start: total - TAIL_BYTES,
            length: TAIL_BYTES,
        });
    } else if total > first_len {
        ranges.push(ByteRange {
            start: first_len,
            length: total - first_len,
        });
    }
    ranges
}

/// Identifies a single playback instance within an authenticated Emby session.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PlaybackInstanceKey {
    pub auth_session_id: String,
    pub play_session_id: String,
}

impl PlaybackInstanceKey {
    pub fn new(auth_session_id: impl Into<String>, play_session_id: Option<&str>) -> Self {
        Self {
            auth_session_id: auth_session_id.into(),
            play_session_id: play_session_id
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("")
                .to_string(),
        }
    }

    /// Construct a validated key without allocating an oversized `play_session_id`.
    /// Returns `None` when `auth_session_id` is empty or `play_session_id` exceeds
    /// [`MAX_PLAY_SESSION_ID_BYTES`]. An omitted/blank `play_session_id` stays valid
    /// as `""` to preserve legacy Emby clients that do not supply `PlaySessionId`.
    pub fn try_new(
        auth_session_id: impl Into<String>,
        play_session_id: Option<&str>,
    ) -> Option<Self> {
        let trimmed_play = match play_session_id.map(str::trim) {
            None | Some("") => "",
            Some(id) if id.len() <= MAX_PLAY_SESSION_ID_BYTES => id,
            Some(_) => return None,
        };
        let auth_session_id = auth_session_id.into();
        if auth_session_id.trim().is_empty() {
            return None;
        }
        Some(Self {
            auth_session_id,
            play_session_id: trimmed_play.to_string(),
        })
    }

    pub fn is_valid(&self) -> bool {
        !self.auth_session_id.trim().is_empty()
            && self.play_session_id.len() <= MAX_PLAY_SESSION_ID_BYTES
    }
}

/// Resolution and next-file hints have independent, finite retry budgets.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AttemptBudget {
    Ready(u8),
    InFlight(u8),
    Done,
}

impl AttemptBudget {
    fn begin(&mut self) -> bool {
        let Self::Ready(remaining) = *self else {
            return false;
        };
        *self = Self::InFlight(remaining);
        true
    }

    fn finish(&mut self, error: Option<&GrpcWebError>) {
        if let Self::InFlight(remaining) = *self {
            *self = if remaining > 1 && error.is_some_and(GrpcWebError::is_transient) {
                Self::Ready(remaining - 1)
            } else {
                Self::Done
            };
        }
    }
}

struct ActivePlaybackInstance {
    generation: u64,
    canon_server_path: String,
    cloud_path: Option<String>,
    last_seen: Instant,
    retry_sweep_after: Option<Instant>,
    last_used_seq: u64,
    resolution: AttemptBudget,
    next_hint: AttemptBudget,
}

impl ActivePlaybackInstance {
    fn expired_at(&self, at: Instant) -> bool {
        at.saturating_duration_since(self.last_seen) >= STALE_SESSION_TTL
    }

    fn next_sweep_deadline(&self) -> Instant {
        let expiry = self.last_seen + STALE_SESSION_TTL;
        match self.retry_sweep_after {
            Some(retry_at) if retry_at > expiry => retry_at,
            _ => expiry,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct StartedPlaybackToken {
    pub(crate) key: PlaybackInstanceKey,
    pub(crate) canon_path: String,
    pub(crate) generation: u64,
    pub(crate) released_clouds: Vec<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct ProgressAction {
    pub(crate) key: PlaybackInstanceKey,
    pub(crate) canon_path: String,
    pub(crate) generation: u64,
    pub(crate) cached_cloud_path: Option<String>,
    pub(crate) trigger_next_hint: bool,
    pub(crate) released_clouds: Vec<String>,
}

#[derive(Clone, Copy)]
struct DirectEntry {
    registered_at: Instant,
    last_used_seq: u64,
}

#[derive(Default)]
struct PrefetchState {
    next_gen: u64,
    direct_seq: u64,
    instance_seq: u64,
    /// Active server-served playback instances keyed by `(auth_session_id, play_session_id)`.
    instances: HashMap<PlaybackInstanceKey, ActivePlaybackInstance>,
    /// `(auth_session_id, canonical_server_path) -> DirectEntry` session-scoped direct opt-outs.
    direct: HashMap<(String, String), DirectEntry>,
    starts: i64,
    next_file_hints: i64,
    readers_closed: i64,
    direct_skips: i64,
    last_error: Option<String>,
    recent: VecDeque<String>,
}

impl PrefetchState {
    fn next_generation(&mut self) -> u64 {
        self.next_gen = self.next_gen.wrapping_add(1).max(1);
        self.next_gen
    }

    fn next_direct_seq(&mut self) -> u64 {
        self.direct_seq = self.direct_seq.wrapping_add(1).max(1);
        self.direct_seq
    }

    fn next_instance_seq(&mut self) -> u64 {
        self.instance_seq = self.instance_seq.wrapping_add(1).max(1);
        self.instance_seq
    }

    fn is_current_instance(&self, key: &PlaybackInstanceKey, generation: u64) -> bool {
        self.instances
            .get(key)
            .is_some_and(|inst| inst.generation == generation)
    }

    fn current_instance_mut(
        &mut self,
        key: &PlaybackInstanceKey,
        generation: u64,
    ) -> Option<&mut ActivePlaybackInstance> {
        self.instances
            .get_mut(key)
            .filter(|inst| inst.generation == generation)
    }

    fn record(&mut self, entry: String) {
        let stamped = format!(
            "{}  {}",
            Utc::now().format("%H:%M:%S"),
            truncate_recent_entry(&entry)
        );
        self.recent.push_back(stamped);
        while self.recent.len() > MAX_RECENT_ENTRIES {
            self.recent.pop_front();
        }
    }

    fn sweep_direct(&mut self, now: Instant) {
        self.direct
            .retain(|_, entry| now.saturating_duration_since(entry.registered_at) < DIRECT_TTL);
    }

    fn next_stale_deadline(&self) -> Option<Instant> {
        let inst_min = self
            .instances
            .values()
            .map(ActivePlaybackInstance::next_sweep_deadline)
            .min();
        let direct_min = self
            .direct
            .values()
            .map(|entry| entry.registered_at + DIRECT_TTL)
            .min();
        match (inst_min, direct_min) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        }
    }

    fn is_direct(&mut self, auth_session_id: &str, canon_path: &str, now: Instant) -> bool {
        let key = (auth_session_id.to_string(), canon_path.to_string());
        let Some(entry) = self.direct.get(&key).copied() else {
            return false;
        };
        if now.saturating_duration_since(entry.registered_at) >= DIRECT_TTL {
            self.direct.remove(&key);
            return false;
        }
        let seq = self.next_direct_seq();
        if let Some(existing) = self.direct.get_mut(&key) {
            existing.last_used_seq = seq;
        }
        true
    }

    fn insert_direct_bounded(
        &mut self,
        auth_session_id: &str,
        canon_path: String,
        now: Instant,
        max_per_session: usize,
        max_global: usize,
    ) {
        self.sweep_direct(now);
        let key = (auth_session_id.to_string(), canon_path);
        let seq = self.next_direct_seq();
        if let Some(existing) = self.direct.get_mut(&key) {
            existing.registered_at = now;
            existing.last_used_seq = seq;
            return;
        }

        // Enforce per-session LRU capacity first so one abusive session can
        // never push out another session's active direct-playback opt-out.
        loop {
            let session_count = self
                .direct
                .keys()
                .filter(|(sid, _)| sid == auth_session_id)
                .count();
            if session_count < max_per_session {
                break;
            }
            let Some(victim) = self
                .direct
                .iter()
                .filter(|((sid, _), _)| sid == auth_session_id)
                .min_by_key(|(_, entry)| entry.last_used_seq)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            self.direct.remove(&victim);
        }

        // Enforce global LRU capacity across all sessions.
        while self.direct.len() >= max_global {
            let Some(victim) = self
                .direct
                .iter()
                .min_by_key(|(_, entry)| entry.last_used_seq)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            self.direct.remove(&victim);
        }

        self.direct.insert(
            key,
            DirectEntry {
                registered_at: now,
                last_used_seq: seq,
            },
        );
    }

    fn has_active_cloud_ref(&self, cloud_path: &str) -> bool {
        self.instances
            .values()
            .any(|inst| inst.cloud_path.as_deref() == Some(cloud_path))
    }

    fn collect_unreferenced(&self, candidates: Vec<String>) -> Vec<String> {
        let mut released = Vec::new();
        for cloud_path in candidates {
            if !self.has_active_cloud_ref(&cloud_path) && !released.contains(&cloud_path) {
                released.push(cloud_path);
            }
        }
        released
    }

    /// Repeated Playing and Progress refresh ownership without resetting the
    /// reader, an in-flight lookup, or the retry budget for this exact path.
    fn touch_instance(
        &mut self,
        key: &PlaybackInstanceKey,
        canon_path: &str,
        now: Instant,
    ) -> Vec<String> {
        self.touch_instance_bounded(
            key,
            canon_path,
            now,
            MAX_INSTANCES_PER_SESSION,
            MAX_INSTANCES_GLOBAL,
        )
    }

    fn touch_existing_instance(
        &mut self,
        key: &PlaybackInstanceKey,
        canon_path: &str,
        now: Instant,
    ) {
        let seq = self.next_instance_seq();
        if let Some(instance) = self.instances.get_mut(key)
            && instance.canon_server_path == canon_path
        {
            instance.last_seen = now;
            instance.retry_sweep_after = None;
            instance.last_used_seq = seq;
        }
    }

    fn touch_instance_bounded(
        &mut self,
        key: &PlaybackInstanceKey,
        canon_path: &str,
        now: Instant,
        max_per_session: usize,
        max_global: usize,
    ) -> Vec<String> {
        let seq = self.next_instance_seq();
        if let Some(instance) = self.instances.get_mut(key)
            && instance.canon_server_path == canon_path
        {
            instance.last_seen = now;
            instance.retry_sweep_after = None;
            instance.last_used_seq = seq;
            return Vec::new();
        }

        let mut released_candidates = Vec::new();
        if !self.instances.contains_key(key) {
            self.evict_instances_for_insert(
                &key.auth_session_id,
                max_per_session,
                max_global,
                &mut released_candidates,
            );
        }

        let generation = self.next_generation();
        if let Some(old) = self.instances.insert(
            key.clone(),
            ActivePlaybackInstance {
                generation,
                canon_server_path: canon_path.to_owned(),
                cloud_path: None,
                last_seen: now,
                retry_sweep_after: None,
                last_used_seq: seq,
                resolution: AttemptBudget::Ready(MAX_PREFETCH_ATTEMPTS),
                next_hint: AttemptBudget::Ready(MAX_PREFETCH_ATTEMPTS),
            },
        ) && let Some(cloud_path) = old.cloud_path
        {
            released_candidates.push(cloud_path);
        }
        self.collect_unreferenced(released_candidates)
    }

    fn evict_instances_for_insert(
        &mut self,
        auth_session_id: &str,
        max_per_session: usize,
        max_global: usize,
        released_candidates: &mut Vec<String>,
    ) {
        // Enforce per-session LRU capacity first so one abusive session cannot
        // push out another session's active playback instances.
        loop {
            let session_count = self
                .instances
                .keys()
                .filter(|existing| existing.auth_session_id == auth_session_id)
                .count();
            if session_count < max_per_session {
                break;
            }
            let Some(victim) = self
                .instances
                .iter()
                .filter(|(existing, _)| existing.auth_session_id == auth_session_id)
                .min_by_key(|(_, inst)| (inst.last_seen, inst.last_used_seq))
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            if let Some(evicted) = self.instances.remove(&victim)
                && let Some(cloud_path) = evicted.cloud_path
            {
                released_candidates.push(cloud_path);
            }
        }

        // Enforce global LRU capacity across all sessions.
        while self.instances.len() >= max_global {
            let Some(victim) = self
                .instances
                .iter()
                .min_by_key(|(_, inst)| (inst.last_seen, inst.last_used_seq))
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            if let Some(evicted) = self.instances.remove(&victim)
                && let Some(cloud_path) = evicted.cloud_path
            {
                released_candidates.push(cloud_path);
            }
        }
    }

    fn release_keys<'a>(
        &mut self,
        keys: impl IntoIterator<Item = &'a PlaybackInstanceKey>,
    ) -> Vec<String> {
        let candidates = keys
            .into_iter()
            .filter_map(|key| self.instances.remove(key)?.cloud_path)
            .collect();
        self.collect_unreferenced(candidates)
    }

    fn release_session_instances(
        &mut self,
        auth_session_id: &str,
        canon_path: Option<&str>,
    ) -> Vec<String> {
        let keys: Vec<_> = self
            .instances
            .iter()
            .filter(|(key, inst)| {
                key.auth_session_id == auth_session_id
                    && canon_path.is_none_or(|path| inst.canon_server_path == path)
            })
            .map(|(key, _)| key.clone())
            .collect();
        self.release_keys(&keys)
    }

    fn release_stopped(
        &mut self,
        key: &PlaybackInstanceKey,
        canon_path: Option<&str>,
    ) -> Vec<String> {
        // Clear session-scoped direct marker for this session/path.
        match canon_path {
            Some(path) => {
                self.direct
                    .remove(&(key.auth_session_id.clone(), path.to_string()));
            }
            None if key.play_session_id.is_empty() => {
                self.direct
                    .retain(|(sid, _), _| sid != &key.auth_session_id);
            }
            None => {} // An old ID cannot retire a newer path's direct marker.
        }

        if key.play_session_id.is_empty() {
            return self.release_session_instances(&key.auth_session_id, canon_path);
        }

        // Always release the explicit ID first. A client may also have started
        // without a PlaySessionId and supplied one only on Stop.
        let fallback = canon_path.and_then(|path| {
            let fallback = PlaybackInstanceKey::new(&key.auth_session_id, None);
            self.instances
                .get(&fallback)
                .is_some_and(|inst| inst.canon_server_path == path)
                .then_some(fallback)
        });
        self.release_keys(std::iter::once(key).chain(fallback.as_ref()))
    }

    // Keep the only record of each reader until its cleanup has run. If the
    // sweep is cancelled, unfinished readers are still visible on the next pass.
    fn stale_paths(&mut self, now: Instant) -> HashSet<String> {
        self.sweep_direct(now);
        let mut paths = HashSet::new();
        self.instances.retain(|_, instance| {
            if !instance.expired_at(now) {
                return true;
            }
            if let Some(path) = &instance.cloud_path {
                instance.retry_sweep_after = Some(now + INTERRUPTED_SWEEP_RETRY_DELAY);
                paths.insert(path.clone());
                true
            } else {
                false
            }
        });
        paths
    }

    fn drain_all_cloud_paths(&mut self) -> Vec<String> {
        let mut seen = HashSet::new();
        let mut clouds = Vec::new();
        for (_, inst) in self.instances.drain() {
            if let Some(cp) = inst.cloud_path
                && seen.insert(cp.clone())
            {
                clouds.push(cp);
            }
        }
        clouds
    }
}

pub struct PlaybackPrefetchService {
    state: Mutex<PrefetchState>,
    path_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    rpc_semaphore: Arc<tokio::sync::Semaphore>,
    activity_notify: Arc<tokio::sync::Notify>,
    #[cfg(test)]
    state_notify: tokio::sync::Notify,
}

impl Default for PlaybackPrefetchService {
    fn default() -> Self {
        Self::new()
    }
}

impl PlaybackPrefetchService {
    pub fn new() -> Self {
        Self::with_rpc_concurrency(MAX_CONCURRENT_PREFETCH_RPCS)
    }

    pub(crate) fn with_activity_notify(activity_notify: Arc<tokio::sync::Notify>) -> Self {
        Self::with_rpc_concurrency_and_notify(MAX_CONCURRENT_PREFETCH_RPCS, activity_notify)
    }

    pub(crate) fn with_rpc_concurrency(max_concurrent_rpcs: usize) -> Self {
        Self::with_rpc_concurrency_and_notify(
            max_concurrent_rpcs,
            Arc::new(tokio::sync::Notify::new()),
        )
    }

    pub(crate) fn with_rpc_concurrency_and_notify(
        max_concurrent_rpcs: usize,
        activity_notify: Arc<tokio::sync::Notify>,
    ) -> Self {
        Self {
            state: Mutex::default(),
            path_locks: Mutex::default(),
            rpc_semaphore: Arc::new(tokio::sync::Semaphore::new(max_concurrent_rpcs)),
            activity_notify,
            #[cfg(test)]
            state_notify: tokio::sync::Notify::new(),
        }
    }

    /// Returns an event handle notified whenever `instances` or `direct` gains
    /// a new entry from empty (or an earlier stale deadline), or when the
    /// owning [`crate::CloudDriveService`] is reconfigured.
    pub fn prefetch_activity_notify(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.activity_notify)
    }

    /// Returns the earliest `tokio::time::Instant` at which any active
    /// `instances` or `direct` entry expires, or `None` when both are empty.
    pub fn next_stale_prefetch_deadline(&self) -> Option<Instant> {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.next_stale_deadline()
    }

    #[cfg(test)]
    async fn wait_for_state(&self, timeout: Duration, predicate: impl Fn(&PrefetchState) -> bool) {
        tokio::time::timeout(timeout, async {
            loop {
                let notified = self.state_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                {
                    let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    if predicate(&guard) {
                        return;
                    }
                }
                notified.await;
            }
        })
        .await
        .expect("timed out waiting for PlaybackPrefetchService state");
    }

    pub(crate) fn try_acquire_rpc_permit(&self) -> Option<tokio::sync::OwnedSemaphorePermit> {
        Arc::clone(&self.rpc_semaphore).try_acquire_owned().ok()
    }

    pub(crate) fn touch_existing_instance(&self, key: &PlaybackInstanceKey, server_path: &str) {
        if !key.is_valid() || server_path.is_empty() || server_path.len() > MAX_DIRECT_PATH_BYTES {
            return;
        }
        let Some(canon) = PathFormat::canonical(server_path) else {
            return;
        };
        if canon.len() > MAX_DIRECT_PATH_BYTES {
            return;
        }
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.touch_existing_instance(key, &canon, Instant::now());
    }

    fn lock_for_cloud_path(&self, cloud_path: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self.path_locks.lock().unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            locks
                .entry(cloud_path.to_string())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    fn prune_unused_path_locks(&self) {
        let mut locks = self.path_locks.lock().unwrap_or_else(|e| e.into_inner());
        locks.retain(|_, lock| Arc::strong_count(lock) > 1);
    }

    pub fn status(&self, cfg: &CloudDriveConfig) -> PrefetchStatusDto {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.sweep_direct(Instant::now());
        PrefetchStatusDto {
            enabled: cfg.enable_playback_prefetch,
            running: cfg.enable_playback_prefetch && cfg.is_configured(),
            head_megabytes: cfg.prefetch_head_megabytes,
            starts: guard.starts,
            next_file_hints: guard.next_file_hints,
            readers_closed: guard.readers_closed,
            direct_skips: guard.direct_skips,
            direct_paths: guard.direct.len(),
            last_error: guard.last_error.clone(),
            recent: guard.recent.iter().cloned().collect(),
        }
    }

    /// Publish the marker and detach matching instances in one critical section.
    /// Rejects empty, traversal, or oversized paths. Only the returned cloud
    /// paths need RPCs.
    pub(crate) fn begin_mark_direct(
        &self,
        auth_session_id: &str,
        server_path: &str,
        direct: bool,
    ) -> Result<Vec<String>, &'static str> {
        if server_path.trim().is_empty() {
            return Err("Path is required.");
        }
        if server_path.len() > MAX_DIRECT_PATH_BYTES {
            return Err("Path exceeds maximum allowed length.");
        }
        let Some(canon) = PathFormat::canonical(server_path) else {
            return Err("Invalid path.");
        };
        if canon.len() > MAX_DIRECT_PATH_BYTES {
            return Err("Path exceeds maximum allowed length.");
        }

        let (released, should_notify) = {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let key = (auth_session_id.to_string(), canon.clone());
            if !direct {
                guard.direct.remove(&key);
                guard.record(format!("direct off {canon}"));
                return Ok(Vec::new());
            }

            let prev_deadline = guard.next_stale_deadline();
            let now = Instant::now();
            guard.insert_direct_bounded(
                auth_session_id,
                canon.clone(),
                now,
                MAX_DIRECT_ENTRIES_PER_SESSION,
                MAX_DIRECT_ENTRIES_GLOBAL,
            );
            guard.record(format!("direct {canon}"));
            let released = guard.release_session_instances(auth_session_id, Some(&canon));
            let should_notify = guard
                .next_stale_deadline()
                .is_some_and(|next| prev_deadline.is_none_or(|prev| next < prev));
            (released, should_notify)
        };
        if should_notify {
            self.activity_notify.notify_waiters();
        }
        Ok(released)
    }

    /// Synchronously register a playback start before spawning any async RPC,
    /// guaranteeing deterministic ordering against a subsequent Stop.
    pub(crate) fn begin_start(
        &self,
        cfg: &CloudDriveConfig,
        key: PlaybackInstanceKey,
        server_path: &str,
    ) -> Option<StartedPlaybackToken> {
        if !cfg.enable_playback_prefetch
            || server_path.is_empty()
            || server_path.len() > MAX_DIRECT_PATH_BYTES
            || !key.is_valid()
        {
            return None;
        }
        let canon = PathFormat::canonical(server_path)?;
        if canon.len() > MAX_DIRECT_PATH_BYTES {
            return None;
        }

        let (token, should_notify) = {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let now = Instant::now();
            if guard.is_direct(&key.auth_session_id, &canon, now) {
                guard.direct_skips += 1;
                guard.record(format!("skip start (client-direct) {canon}"));
                return None;
            }
            let prev_deadline = guard.next_stale_deadline();
            let released_clouds = guard.touch_instance(&key, &canon, now);
            let should_notify = guard
                .next_stale_deadline()
                .is_some_and(|next| prev_deadline.is_none_or(|prev| next < prev));
            let instance = guard.instances.get_mut(&key)?;
            if !instance.resolution.begin() {
                drop(guard);
                if should_notify {
                    self.activity_notify.notify_waiters();
                }
                return None;
            }
            let generation = instance.generation;
            (
                StartedPlaybackToken {
                    key,
                    canon_path: canon,
                    generation,
                    released_clouds,
                },
                should_notify,
            )
        };
        if should_notify {
            self.activity_notify.notify_waiters();
        }
        Some(token)
    }

    // Playing and progress-only clients share the same resolve and attachment
    // rules. Stop, PlaybackDirect and reload all remove the active generation.
    async fn resolve_active(
        &self,
        client: &CloudDriveClient,
        key: &PlaybackInstanceKey,
        generation: u64,
        path: &str,
    ) -> Option<(String, i64)> {
        if !self
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_current_instance(key, generation)
        {
            return None;
        }
        let resolved = client.resolve_file(path).await;
        let outcome = {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let seq = guard.next_instance_seq();
            let inst = guard.current_instance_mut(key, generation)?;
            inst.resolution.finish(resolved.as_ref().err());
            match resolved {
                Ok((cloud_path, size)) => {
                    inst.cloud_path = Some(cloud_path.clone());
                    inst.last_seen = Instant::now();
                    inst.retry_sweep_after = None;
                    inst.last_used_seq = seq;
                    Some((cloud_path, size))
                }
                Err(error) => {
                    // Keep the instance (and exhausted budget) until Stop, a path
                    // switch, config reload or inactivity retires it.
                    guard.last_error = Some(format!("resolve playback path: {error}"));
                    None
                }
            }
        };
        #[cfg(test)]
        if outcome.is_some() {
            self.state_notify.notify_waiters();
        }
        outcome
    }

    pub(crate) async fn complete_start(
        &self,
        client: &CloudDriveClient,
        cfg: &CloudDriveConfig,
        token: StartedPlaybackToken,
    ) {
        for prev_cloud in token.released_clouds {
            self.cancel_and_close_if_unused(client, &prev_cloud, None)
                .await;
        }

        let Some((cloud_path, size)) = self
            .resolve_active(client, &token.key, token.generation, &token.canon_path)
            .await
        else {
            return;
        };

        let path_lock = self.lock_for_cloud_path(&cloud_path);
        let _path_guard = path_lock.lock().await;

        // Re-check instance validity under the per-cloud-path mutex before sending the RPC.
        {
            let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if !guard.is_current_instance(&token.key, token.generation) {
                return;
            }
        }

        let head = head_bytes(cfg);
        let request = PrefetchFileRangesRequest {
            path: cloud_path.clone(),
            ranges: build_start_ranges(size, head),
            priority: PrefetchFileRangesRequest::PRIORITY_HIGH,
            ttl_seconds: HINT_TTL_SECONDS,
            replace_existing: true,
        };

        match client.prefetch_file_ranges(&request).await {
            Ok(reply) => {
                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                guard.starts += 1;
                guard.record(format!(
                    "start {cloud_path} (accepted {})",
                    reply.accepted_range_count
                ));
            }
            Err(error) => {
                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                guard.last_error = Some(format!("prefetch start: {error}"));
            }
        }
    }

    #[cfg(test)]
    pub async fn on_playback_start(
        &self,
        client: &CloudDriveClient,
        cfg: &CloudDriveConfig,
        key: PlaybackInstanceKey,
        server_path: &str,
    ) {
        if let Some(token) = self.begin_start(cfg, key, server_path) {
            self.complete_start(client, cfg, token).await;
        }
    }

    /// Synchronously touch or idempotently register a playback instance on Progress
    /// (covering Progress-only clients and unknown-runtime items), and decide whether
    /// an async resolve or >= 90% next-file hint needs to run.
    pub(crate) fn begin_progress(
        &self,
        cfg: &CloudDriveConfig,
        key: PlaybackInstanceKey,
        server_path: &str,
        position_ticks: i64,
        run_time_ticks: Option<i64>,
    ) -> Option<ProgressAction> {
        if !cfg.enable_playback_prefetch
            || server_path.is_empty()
            || server_path.len() > MAX_DIRECT_PATH_BYTES
            || !key.is_valid()
        {
            return None;
        }
        let canon = PathFormat::canonical(server_path)?;
        if canon.len() > MAX_DIRECT_PATH_BYTES {
            return None;
        }

        let past_threshold = run_time_ticks.is_some_and(|rt| {
            rt > 0
                && position_ticks > 0
                && (position_ticks as f64) / (rt as f64) >= NEXT_FILE_THRESHOLD
        });

        let (action, should_notify) = {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let now = Instant::now();
            if guard.is_direct(&key.auth_session_id, &canon, now) {
                if past_threshold {
                    guard.direct_skips += 1;
                    guard.record(format!("skip next (client-direct) {canon}"));
                }
                return None;
            }

            let prev_deadline = guard.next_stale_deadline();
            let released_clouds = guard.touch_instance(&key, &canon, now);
            let should_notify = guard
                .next_stale_deadline()
                .is_some_and(|next| prev_deadline.is_none_or(|prev| next < prev));
            let inst = guard.instances.get_mut(&key)?;
            let resolve = inst.cloud_path.is_none();
            if resolve && !inst.resolution.begin() {
                drop(guard);
                if should_notify {
                    self.activity_notify.notify_waiters();
                }
                return None;
            }
            let generation = inst.generation;
            // Reserve the hint only after a successful lookup. Failed resolution
            // must not spend a hint attempt or leave one permanently in flight.
            let trigger_next_hint = past_threshold && (resolve || inst.next_hint.begin());
            if !resolve && !trigger_next_hint {
                (None, should_notify)
            } else {
                (
                    Some(ProgressAction {
                        key,
                        canon_path: canon,
                        generation,
                        cached_cloud_path: inst.cloud_path.clone(),
                        trigger_next_hint,
                        released_clouds,
                    }),
                    should_notify,
                )
            }
        };
        if should_notify {
            self.activity_notify.notify_waiters();
        }
        action
    }

    pub(crate) async fn complete_progress(
        &self,
        client: &CloudDriveClient,
        cfg: &CloudDriveConfig,
        action: ProgressAction,
    ) {
        for prev_cloud in action.released_clouds {
            self.cancel_and_close_if_unused(client, &prev_cloud, None)
                .await;
        }

        let cloud_path = match action.cached_cloud_path {
            Some(path) => path,
            None => {
                let Some((path, _)) = self
                    .resolve_active(client, &action.key, action.generation, &action.canon_path)
                    .await
                else {
                    return;
                };
                if !action.trigger_next_hint
                    || !self
                        .state
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .current_instance_mut(&action.key, action.generation)
                        .is_some_and(|inst| inst.next_hint.begin())
                {
                    return;
                }
                path
            }
        };
        let result = self
            .submit_next_hint(
                client,
                cfg,
                &action.key,
                action.generation,
                &action.canon_path,
                &cloud_path,
            )
            .await;
        self.finish_next_hint(&action.key, action.generation, result);
    }

    async fn submit_next_hint(
        &self,
        client: &CloudDriveClient,
        cfg: &CloudDriveConfig,
        key: &PlaybackInstanceKey,
        generation: u64,
        canon: &str,
        cloud_path: &str,
    ) -> Result<Option<String>, GrpcWebError> {
        let Some(path) = next_video_path(client, cloud_path).await? else {
            return Ok(None);
        };
        let request = PrefetchFileRangesRequest {
            path: path.clone(),
            ranges: vec![ByteRange {
                start: 0,
                length: head_bytes(cfg),
            }],
            priority: PrefetchFileRangesRequest::PRIORITY_NORMAL,
            ttl_seconds: HINT_TTL_SECONDS,
            replace_existing: false,
        };
        let lock = self.lock_for_cloud_path(&path);
        let _path_guard = lock.lock().await;
        {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if !state.is_current_instance(key, generation)
                || state.is_direct(&key.auth_session_id, canon, Instant::now())
            {
                return Ok(None);
            }
        }
        client.prefetch_file_ranges(&request).await?;
        Ok(Some(path))
    }

    fn finish_next_hint(
        &self,
        key: &PlaybackInstanceKey,
        generation: u64,
        result: Result<Option<String>, GrpcWebError>,
    ) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(instance) = state.current_instance_mut(key, generation) else {
            return;
        };
        instance.next_hint.finish(result.as_ref().err());
        match result {
            Ok(Some(path)) => {
                state.next_file_hints += 1;
                state.record(format!("next {path}"));
            }
            Ok(None) => {}
            Err(error) => state.last_error = Some(format!("prefetch next: {error}")),
        }
    }

    #[cfg(test)]
    pub async fn on_playback_progress(
        &self,
        client: &CloudDriveClient,
        cfg: &CloudDriveConfig,
        key: PlaybackInstanceKey,
        server_path: &str,
        position_ticks: i64,
        run_time_ticks: Option<i64>,
    ) {
        if let Some(action) =
            self.begin_progress(cfg, key, server_path, position_ticks, run_time_ticks)
        {
            self.complete_progress(client, cfg, action).await;
        }
    }

    /// Synchronously invalidate a stopped playback instance and return cloud
    /// paths whose active refcount just dropped to 0.
    pub(crate) fn begin_stopped(
        &self,
        key: &PlaybackInstanceKey,
        server_path: Option<&str>,
    ) -> Vec<String> {
        let canon = server_path.and_then(PathFormat::canonical);
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.release_stopped(key, canon.as_deref())
    }

    pub(crate) async fn complete_stopped(
        &self,
        client: &CloudDriveClient,
        released_clouds: Vec<String>,
    ) {
        for cloud_path in released_clouds {
            self.cancel_and_close_if_unused(client, &cloud_path, None)
                .await;
        }
    }

    #[cfg(test)]
    pub async fn on_playback_stopped(
        &self,
        client: Option<&CloudDriveClient>,
        key: &PlaybackInstanceKey,
        server_path: Option<&str>,
    ) {
        let released_clouds = self.begin_stopped(key, server_path);
        if let Some(client) = client {
            self.complete_stopped(client, released_clouds).await;
        }
    }

    pub async fn sweep_stale_sessions(&self, client: Option<&CloudDriveClient>) {
        let at = Instant::now();
        let paths = self
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .stale_paths(at);
        for path in paths {
            if let Some(client) = client {
                self.cancel_and_close_if_unused(client, &path, Some(at))
                    .await;
            }
            // Playback may have restarted or reported progress during either RPC.
            self.state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .instances
                .retain(|_, inst| {
                    inst.cloud_path.as_deref() != Some(path.as_str()) || !inst.expired_at(at)
                });
        }
        self.prune_unused_path_locks();
    }

    pub(crate) fn reset_failed_lookups(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state
            .instances
            .retain(|_, inst| inst.cloud_path.is_some() || inst.resolution != AttemptBudget::Done);
    }

    pub(crate) fn drain_all_cloud_paths(&self) -> Vec<String> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.drain_all_cloud_paths()
    }

    async fn cancel_and_close_if_unused(
        &self,
        client: &CloudDriveClient,
        cloud_path: &str,
        sweep_at: Option<Instant>,
    ) {
        let path_lock = self.lock_for_cloud_path(cloud_path);
        let _path_guard = path_lock.lock().await;

        let is_in_use = |this: &Self| {
            let guard = this.state.lock().unwrap_or_else(|e| e.into_inner());
            let mut instances = guard
                .instances
                .values()
                .filter(|instance| instance.cloud_path.as_deref() == Some(cloud_path))
                .peekable();
            // A concurrent explicit stop owns cleanup if it already removed
            // the last stale reference while this sweep waited for the path.
            if let Some(at) = sweep_at {
                instances.peek().is_none() || instances.any(|instance| !instance.expired_at(at))
            } else {
                instances.peek().is_some()
            }
        };

        if is_in_use(self) {
            return;
        }
        if let Err(error) = client.cancel_file_prefetch(cloud_path).await {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.last_error = Some(format!("prefetch cancel: {error}"));
        }
        // Re-check after cancel RPC: a rapid restart may have registered a fresh playback.
        if is_in_use(self) {
            return;
        }
        match client.close_file_reader(cloud_path).await {
            Ok(()) => {
                {
                    let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    guard.readers_closed += 1;
                    guard.record(format!("stop {cloud_path}"));
                }
                #[cfg(test)]
                self.state_notify.notify_waiters();
            }
            Err(error) => {
                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                guard.last_error = Some(format!("prefetch stop: {error}"));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use super::*;
    use crate::{
        proto::{ByteRange, MountPoint, PrefetchFileRangesRequest},
        test_mock::{MockCloudFile, MockServer, MockState},
    };

    #[test]
    fn only_transient_hint_failures_can_retry_and_the_budget_is_finite() {
        let mut hint = super::AttemptBudget::Ready(3);
        for _ in 0..3 {
            assert!(hint.begin());
            assert!(!hint.begin());
            hint.finish(Some(&GrpcWebError::Timeout("timed out".into())));
        }
        assert!(!hint.begin());
        let mut hint = super::AttemptBudget::Ready(3);
        assert!(hint.begin());
        hint.finish(Some(&GrpcWebError::Framing("missing status".into())));
        assert!(!hint.begin());
    }

    fn base_state() -> Arc<MockState> {
        let state = MockState::new();
        *state.mounts.lock().unwrap() = vec![MountPoint {
            mount_path: "/CloudNAS".into(),
            source_dir: "/".into(),
            local_mount: true,
            read_only: false,
            is_mounted: true,
        }];
        state
    }

    #[test]
    fn next_video_requires_current_and_obeys_bound_and_natural_order() {
        let mut selector = NextVideo::default();
        for name in ["E20.mkv", "E10.mkv", "E9.srt", "../E11.mkv", "E9.mkv"] {
            selector.consider("E9.mkv", name.into(), false);
        }
        selector.scanned = MAX_VIDEO_SIBLINGS_SCAN;
        selector.consider("E9.mkv", "E9a.mkv".into(), false);
        assert_eq!(selector.selected().as_deref(), Some("E10.mkv"));
        let mut missing = NextVideo::default();
        missing.consider("E9.mkv", "E10.mkv".into(), false);
        assert!(missing.selected().is_none());
    }

    #[tokio::test]
    async fn permanent_lookup_failure_is_scoped_to_instance_and_path() -> Result<(), GrpcWebError> {
        let state = base_state();
        let server = MockServer::start(state.clone()).await;
        let cfg = CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            enable_playback_prefetch: true,
            ..Default::default()
        };
        let client = CloudDriveClient::new(cfg.clone())?;
        let svc = PlaybackPrefetchService::new();
        for (id, file, calls) in [("a", "one", 1), ("a", "two", 2), ("b", "two", 3)] {
            let key = PlaybackInstanceKey::new("session", Some(id));
            let path = format!("/CloudNAS/115/{file}.mkv");
            for _ in 0..5 {
                svc.on_playback_progress(&client, &cfg, key.clone(), &path, 95, Some(100))
                    .await;
            }
            assert_eq!(state.find_file_calls.load(Ordering::SeqCst), calls);
        }
        assert!(svc.status(&cfg).last_error.is_some());
        Ok(())
    }

    #[tokio::test]
    async fn start_warms_head_and_tail_and_90_percent_skips_nfo_for_natural_next_video() {
        let state = base_state();
        let file_size: i64 = 100 * 1024 * 1024;
        state.files.lock().unwrap().push(MockCloudFile {
            name: "Show.S01E9.mkv".into(),
            full_path: "/115/TV/Show/S01/Show.S01E9.mkv".into(),
            size: file_size,
            is_dir: false,
            cloud_api: None,
        });
        state.subfiles.lock().unwrap().insert(
            "/115/TV/Show/S01".into(),
            vec![
                MockCloudFile {
                    name: "Show.S01E9.mkv".into(),
                    full_path: "/115/TV/Show/S01/Show.S01E9.mkv".into(),
                    size: file_size,
                    is_dir: false,
                    cloud_api: None,
                },
                MockCloudFile {
                    name: "Show.S01E9.nfo".into(),
                    full_path: "/115/TV/Show/S01/Show.S01E9.nfo".into(),
                    size: 2048,
                    is_dir: false,
                    cloud_api: None,
                },
                MockCloudFile {
                    name: "Show.S01E9.zh.srt".into(),
                    full_path: "/115/TV/Show/S01/Show.S01E9.zh.srt".into(),
                    size: 16384,
                    is_dir: false,
                    cloud_api: None,
                },
                MockCloudFile {
                    name: "Show.S01E10.mkv".into(),
                    full_path: "/115/TV/Show/S01/Show.S01E10.mkv".into(),
                    size: file_size,
                    is_dir: false,
                    cloud_api: None,
                },
            ],
        );
        let server = MockServer::start(state.clone()).await;
        let cfg = CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            enable_playback_prefetch: true,
            ..Default::default()
        };
        assert_eq!(cfg.prefetch_head_megabytes, 32);
        let client = CloudDriveClient::new(cfg.clone()).unwrap();
        let svc = PlaybackPrefetchService::new();

        let key = PlaybackInstanceKey::new("sess-1", Some("play-1"));
        let path = "/CloudNAS/115/TV/Show/S01/Show.S01E9.mkv";
        svc.on_playback_start(&client, &cfg, key.clone(), path)
            .await;

        assert_eq!(state.find_file_calls.load(Ordering::SeqCst), 1);
        {
            let prefetches = state.prefetches.lock().unwrap();
            assert_eq!(prefetches.len(), 1);
            assert_eq!(prefetches[0].path, "/115/TV/Show/S01/Show.S01E9.mkv");
            assert_eq!(
                prefetches[0].priority,
                PrefetchFileRangesRequest::PRIORITY_HIGH
            );
            assert_eq!(prefetches[0].ttl_seconds, 3600);
            assert!(prefetches[0].replace_existing);
            assert_eq!(
                prefetches[0].ranges,
                vec![
                    ByteRange {
                        start: 0,
                        length: 32 * 1024 * 1024,
                    },
                    ByteRange {
                        start: (file_size as u64) - (4 * 1024 * 1024),
                        length: 4 * 1024 * 1024,
                    },
                ]
            );
        }

        svc.on_playback_progress(&client, &cfg, key.clone(), path, 500, Some(1000))
            .await;
        assert_eq!(state.prefetches.lock().unwrap().len(), 1);

        svc.on_playback_progress(&client, &cfg, key.clone(), path, 910, Some(1000))
            .await;
        svc.on_playback_progress(&client, &cfg, key, path, 950, Some(1000))
            .await;

        assert_eq!(
            state.find_file_calls.load(Ordering::SeqCst),
            1,
            "90% progress must reuse cached cloud_path without re-calling FindFileByPath"
        );
        {
            let prefetches = state.prefetches.lock().unwrap();
            assert_eq!(prefetches.len(), 2);
            assert_eq!(prefetches[1].path, "/115/TV/Show/S01/Show.S01E10.mkv");
            assert_eq!(
                prefetches[1].priority,
                PrefetchFileRangesRequest::PRIORITY_NORMAL
            );
            assert_eq!(prefetches[1].ttl_seconds, 3600);
            assert!(!prefetches[1].replace_existing);
            assert_eq!(
                prefetches[1].ranges,
                vec![ByteRange {
                    start: 0,
                    length: 32 * 1024 * 1024,
                }]
            );
        }
    }

    #[test]
    fn superseded_stop_without_history_only_releases_its_own_reader() {
        let mut state = PrefetchState::default();
        let now = Instant::now();
        let old = PlaybackInstanceKey::new("login", Some("old"));
        let new = PlaybackInstanceKey::new("login", Some("new"));
        for (key, path) in [(&old, "/old"), (&new, "/new")] {
            state.touch_instance(key, path, now);
            let Some(instance) = state.instances.get_mut(key) else {
                panic!("missing playback instance");
            };
            instance.cloud_path = Some(path.into());
        }
        state.insert_direct_bounded("login", "/direct".into(), now, 4, 4);
        assert_eq!(state.release_stopped(&old, None), ["/old"]);
        assert!(state.release_stopped(&old, None).is_empty());
        assert!(state.instances.contains_key(&new));
        assert!(state.is_direct("login", "/direct", now));
    }

    #[test]
    fn stop_releases_explicit_id_then_only_the_matching_fallback() {
        let mut state = PrefetchState::default();
        let now = Instant::now();
        let explicit = PlaybackInstanceKey::new("session", Some("old"));
        let fallback = PlaybackInstanceKey::new("session", None);
        let other = PlaybackInstanceKey::new("session", Some("new"));
        for (key, path, cloud) in [
            (&explicit, "/old", "/a"),
            (&fallback, "/new", "/b"),
            (&other, "/new", "/c"),
        ] {
            state.touch_instance(key, path, now);
            state.instances.get_mut(key).unwrap().cloud_path = Some(cloud.into());
        }

        assert_eq!(state.release_stopped(&explicit, Some("/new")), ["/a", "/b"]);
        assert!(state.instances.contains_key(&other));
        assert!(state.release_stopped(&fallback, Some("/old")).is_empty());
        assert_eq!(state.release_stopped(&fallback, None), ["/c"]);
    }

    #[tokio::test]
    async fn interrupted_sweep_keeps_unfinished_readers_and_rechecks_live_instances() {
        let state = base_state();
        let server = MockServer::start(state.clone()).await;
        let client = CloudDriveClient::new(CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            enable_playback_prefetch: true,
            ..Default::default()
        })
        .unwrap();
        let svc = PlaybackPrefetchService::new();
        let old = Instant::now() - STALE_SESSION_TTL - Duration::from_secs(1);
        let live = PlaybackInstanceKey::new("session", Some("live"));
        let gone = PlaybackInstanceKey::new("session", Some("gone"));
        {
            let mut guard = svc.state.lock().unwrap();
            for (key, path) in [(&live, "/live"), (&gone, "/gone")] {
                guard.touch_instance(key, path, old);
                guard.instances.get_mut(key).unwrap().cloud_path = Some(path.into());
            }
        }
        let live_lock = svc.lock_for_cloud_path("/live");
        let gone_lock = svc.lock_for_cloud_path("/gone");
        let live_guard = live_lock.lock().await;
        let gone_guard = gone_lock.lock().await;
        tokio::select! {
            biased;
            _ = svc.sweep_stale_sessions(Some(&client)) => panic!("sweep should wait for path ownership"),
            _ = std::future::ready(()) => {}
        }
        drop(live_guard);
        drop(gone_guard);
        svc.state
            .lock()
            .unwrap()
            .instances
            .get_mut(&live)
            .unwrap()
            .last_seen = Instant::now();
        svc.sweep_stale_sessions(Some(&client)).await;
        assert_eq!(state.closed_readers.lock().unwrap().as_slice(), ["/gone"]);
        assert_eq!(svc.state.lock().unwrap().instances.len(), 1);
    }

    #[tokio::test]
    async fn multi_session_and_play_session_id_refcounting_isolates_instances() {
        let state = base_state();
        state.files.lock().unwrap().push(MockCloudFile {
            name: "Movie.mkv".into(),
            full_path: "/115/Movies/Movie.mkv".into(),
            size: 50 * 1024 * 1024,
            is_dir: false,
            cloud_api: None,
        });
        let server = MockServer::start(state.clone()).await;
        let cfg = CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            enable_playback_prefetch: true,
            ..Default::default()
        };
        let client = CloudDriveClient::new(cfg.clone()).unwrap();
        let svc = PlaybackPrefetchService::new();

        let path = "/CloudNAS/115/Movies/Movie.mkv";
        // Same auth session restarting with a new PlaySessionId
        let old_play = PlaybackInstanceKey::new("sess-A", Some("play-old"));
        let new_play = PlaybackInstanceKey::new("sess-A", Some("play-new"));
        svc.on_playback_start(&client, &cfg, old_play.clone(), path)
            .await;
        svc.on_playback_start(&client, &cfg, new_play.clone(), path)
            .await;

        // Late stop from old player MUST NOT close the new player's reader!
        svc.on_playback_stopped(Some(&client), &old_play, Some(path))
            .await;
        assert!(state.cancelled_prefetches.lock().unwrap().is_empty());
        assert!(state.closed_readers.lock().unwrap().is_empty());

        svc.on_playback_stopped(Some(&client), &new_play, Some(path))
            .await;
        assert_eq!(
            state.cancelled_prefetches.lock().unwrap().as_slice(),
            &["/115/Movies/Movie.mkv".to_string()]
        );
        assert_eq!(
            state.closed_readers.lock().unwrap().as_slice(),
            &["/115/Movies/Movie.mkv".to_string()]
        );
    }

    #[tokio::test]
    async fn mark_direct_detaches_active_start_before_slow_reader_cleanup() {
        let state = base_state();
        let cloud_path = "/115/Movies/Race.mkv";
        state.files.lock().unwrap().push(MockCloudFile {
            name: "Race.mkv".into(),
            full_path: cloud_path.into(),
            size: 50 * 1024 * 1024,
            is_dir: false,
            cloud_api: None,
        });
        state.cancel_pause.arm();
        let server = MockServer::start(state.clone()).await;
        let service = crate::CloudDriveService::new(CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            enable_playback_prefetch: true,
            ..Default::default()
        });
        let path = "/CloudNAS/115/Movies/Race.mkv";
        let key = PlaybackInstanceKey::new("session", Some("play"));
        let snap = service.snapshot();
        snap.prefetch
            .on_playback_start(
                snap.client.as_ref().unwrap(),
                &snap.config,
                key.clone(),
                path,
            )
            .await;
        assert_eq!(service.prefetch_status().starts, 1);
        {
            let guard = snap.prefetch.state.lock().unwrap();
            assert!(guard.instances.contains_key(&key));
        }

        let result = service.mark_direct("session", path, true);
        assert!(result.accepted && result.direct);
        state.cancel_pause.wait_for_call().await;
        assert_eq!(service.prefetch_status().direct_paths, 1);
        assert!(snap.prefetch.state.lock().unwrap().instances.is_empty());
        assert!(state.closed_readers.lock().unwrap().is_empty());

        state.cancel_pause.resume();
        snap.prefetch
            .wait_for_state(Duration::from_secs(3), |st| st.readers_closed > 0)
            .await;
        assert_eq!(
            state.cancelled_prefetches.lock().unwrap().as_slice(),
            &[cloud_path]
        );
        assert_eq!(
            state.closed_readers.lock().unwrap().as_slice(),
            &[cloud_path]
        );
    }

    #[tokio::test]
    async fn mark_direct_is_scoped_to_calling_session_and_does_not_close_other_sessions() {
        let state = base_state();
        state.files.lock().unwrap().push(MockCloudFile {
            name: "Shared.mkv".into(),
            full_path: "/115/Movies/Shared.mkv".into(),
            size: 50 * 1024 * 1024,
            is_dir: false,
            cloud_api: None,
        });
        let server = MockServer::start(state.clone()).await;
        let cfg = CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            enable_playback_prefetch: true,
            ..Default::default()
        };
        let client = CloudDriveClient::new(cfg.clone()).unwrap();
        let svc = PlaybackPrefetchService::new();

        let path = "/CloudNAS/115/Movies/Shared.mkv";
        // Session A streams through Linlang
        let sess_a = PlaybackInstanceKey::new("sess-A", Some("play-a"));
        svc.on_playback_start(&client, &cfg, sess_a.clone(), path)
            .await;

        // Session B declares client-direct playback on the same file
        assert!(
            svc.begin_mark_direct("sess-B", path, true)
                .unwrap()
                .is_empty()
        );
        // MUST NOT cancel/close Session A's reader!
        assert!(
            state.closed_readers.lock().unwrap().is_empty(),
            "Session B PlaybackDirect must NOT close Session A's reader"
        );

        // Session B's own Start IS skipped
        svc.on_playback_start(
            &client,
            &cfg,
            PlaybackInstanceKey::new("sess-B", Some("play-b")),
            path,
        )
        .await;
        assert_eq!(svc.status(&cfg).direct_skips, 1);

        // Session C (another server-streamed user) is NOT blocked by Session B's direct flag
        let sess_c = PlaybackInstanceKey::new("sess-C", Some("play-c"));
        svc.on_playback_start(&client, &cfg, sess_c.clone(), path)
            .await;
        assert_eq!(state.prefetches.lock().unwrap().len(), 2);

        // Session A & C stop -> now reader closes once
        svc.on_playback_stopped(Some(&client), &sess_a, Some(path))
            .await;
        assert!(state.closed_readers.lock().unwrap().is_empty());
        svc.on_playback_stopped(Some(&client), &sess_c, Some(path))
            .await;
        assert_eq!(state.closed_readers.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn disabling_prefetch_releases_live_readers_and_cancels_pending_starts() {
        let state = base_state();
        let path = "/CloudNAS/115/Movies/Race.mkv";
        let cloud = "/115/Movies/Race.mkv";
        state.files.lock().unwrap().push(MockCloudFile {
            name: "Race.mkv".into(),
            full_path: cloud.into(),
            size: 50 * 1024 * 1024,
            is_dir: false,
            cloud_api: None,
        });
        let server = MockServer::start(state.clone()).await;
        let mut cfg = CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            enable_playback_prefetch: true,
            ..Default::default()
        };
        let service = crate::CloudDriveService::new(cfg.clone());
        let snap = service.snapshot();
        let client = snap.client.as_ref().unwrap();
        snap.prefetch
            .on_playback_start(client, &cfg, PlaybackInstanceKey::new("live", None), path)
            .await;
        let pending = snap
            .prefetch
            .begin_start(&cfg, PlaybackInstanceKey::new("pending", None), path)
            .unwrap();
        state.cancel_pause.arm();
        cfg.enable_playback_prefetch = false;
        service.reconfigure(cfg);
        state.cancel_pause.wait_for_call().await;
        assert!(snap.prefetch.state.lock().unwrap().instances.is_empty());
        state.cancel_pause.resume();
        snap.prefetch
            .complete_start(client, &snap.config, pending)
            .await;
        service.spawn_playback_start("disabled".into(), None, path.into());
        snap.prefetch
            .wait_for_state(Duration::from_secs(3), |st| st.readers_closed > 0)
            .await;
        assert_eq!(state.closed_readers.lock().unwrap().as_slice(), &[cloud]);
        assert_eq!(state.prefetches.lock().unwrap().len(), 1);
        assert_eq!(state.find_file_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn fast_stop_during_resolve_cancels_start_and_fast_restart_prevents_stale_close() {
        let state = base_state();
        state.files.lock().unwrap().push(MockCloudFile {
            name: "Race.mkv".into(),
            full_path: "/115/Movies/Race.mkv".into(),
            size: 50 * 1024 * 1024,
            is_dir: false,
            cloud_api: None,
        });
        state.find_file_pause.arm();
        let server = MockServer::start(state.clone()).await;
        let cfg = CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            enable_playback_prefetch: true,
            ..Default::default()
        };
        let client = Arc::new(CloudDriveClient::new(cfg.clone()).unwrap());
        let svc = Arc::new(PlaybackPrefetchService::new());
        let path = "/CloudNAS/115/Movies/Race.mkv";

        // 1. Fast exit: begin_start -> immediate begin_stopped while resolve_path is still in-flight
        let fast_key = PlaybackInstanceKey::new("sess-fast", Some("p1"));
        let start_tok = svc.begin_start(&cfg, fast_key.clone(), path).unwrap();
        let start_handle = tokio::spawn({
            let svc = Arc::clone(&svc);
            let client = Arc::clone(&client);
            let cfg = cfg.clone();
            async move { svc.complete_start(&client, &cfg, start_tok).await }
        });
        state.find_file_pause.wait_for_call().await;
        assert!(
            svc.begin_progress(&cfg, fast_key.clone(), path, 10, Some(100))
                .is_none()
        );
        assert!(
            svc.begin_progress(&cfg, fast_key.clone(), path, 95, Some(100))
                .is_none()
        );
        let released = svc.begin_stopped(&fast_key, Some(path));
        assert!(released.is_empty());
        state.find_file_pause.resume();
        start_handle.await.unwrap();
        assert!(
            state.prefetches.lock().unwrap().is_empty(),
            "stopped playback must not issue prefetch after resolve completes"
        );
        assert!(
            svc.state.lock().unwrap().instances.is_empty(),
            "stopped playback must not leak an active instance"
        );

        // 2. Fast restart: cancel_file_prefetch is slow; new playback starts during cancel ->
        //    stale stop must NOT call CloseFileReader!
        state.cancel_pause.arm();
        let k1 = PlaybackInstanceKey::new("sess-1", Some("p1"));
        svc.on_playback_start(&client, &cfg, k1.clone(), path).await;

        let released = svc.begin_stopped(&k1, Some(path));
        assert_eq!(released, vec!["/115/Movies/Race.mkv".to_string()]);
        let stop_handle = tokio::spawn({
            let svc = Arc::clone(&svc);
            let client = Arc::clone(&client);
            async move { svc.complete_stopped(&client, released).await }
        });
        state.cancel_pause.wait_for_call().await;
        // The restarted session attaches its cloud path before waiting for the old cancellation.
        let k2 = PlaybackInstanceKey::new("sess-2", Some("p2"));
        let mut restart = std::pin::pin!(svc.on_playback_start(&client, &cfg, k2.clone(), path));
        tokio::select! {
            _ = &mut restart => panic!("restart must wait for the active cancellation"),
            _ = svc.wait_for_state(Duration::from_secs(3), |st| {
                st.has_active_cloud_ref("/115/Movies/Race.mkv")
            }) => {}
        }
        state.cancel_pause.resume();
        restart.await;
        stop_handle.await.unwrap();
        assert!(
            state.closed_readers.lock().unwrap().is_empty(),
            "stale stop must NOT close reader after a new session registered the same cloud path"
        );
    }

    #[tokio::test]
    async fn progress_only_client_enters_refcount_and_unknown_runtime_refreshes_session() {
        let state = base_state();
        state.files.lock().unwrap().push(MockCloudFile {
            name: "Stream.mkv".into(),
            full_path: "/115/Movies/Stream.mkv".into(),
            size: 50 * 1024 * 1024,
            is_dir: false,
            cloud_api: None,
        });
        let server = MockServer::start(state.clone()).await;
        let cfg = CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            enable_playback_prefetch: true,
            ..Default::default()
        };
        let client = CloudDriveClient::new(cfg.clone()).unwrap();
        let svc = PlaybackPrefetchService::new();
        let path = "/CloudNAS/115/Movies/Stream.mkv";

        let sess_a = PlaybackInstanceKey::new("sess-A", Some("pa"));
        let sess_b = PlaybackInstanceKey::new("sess-B", Some("pb"));
        svc.on_playback_start(&client, &cfg, sess_a.clone(), path)
            .await;
        // Session B skipped Playing and only sends Progress (even with unknown runtime!)
        svc.on_playback_progress(&client, &cfg, sess_b.clone(), path, 100, None)
            .await;

        // Session A stops -> Session B still holds a ref, so reader must stay open!
        svc.on_playback_stopped(Some(&client), &sess_a, Some(path))
            .await;
        assert!(
            state.closed_readers.lock().unwrap().is_empty(),
            "progress-only session B must hold an active refcount"
        );

        // Session B stops -> now reader closes.
        svc.on_playback_stopped(Some(&client), &sess_b, Some(path))
            .await;
        assert_eq!(state.closed_readers.lock().unwrap().len(), 1);
    }

    #[test]
    fn build_start_ranges_covers_file_tail_between_head_and_head_plus_tail() {
        let head = 32 * 1024 * 1024;
        let size = 34 * 1024 * 1024;
        let ranges = build_start_ranges(size, head);
        let covered_end = ranges.iter().map(|r| r.start + r.length).max().unwrap_or(0);
        assert_eq!(
            covered_end, size as u64,
            "tail bytes must be prefetched when head < size <= head + TAIL_BYTES: {ranges:?}"
        );
    }

    #[tokio::test]
    async fn duplicate_playing_on_same_instance_key_does_not_close_live_reader() {
        let state = base_state();
        state.files.lock().unwrap().push(MockCloudFile {
            name: "Movie.mkv".into(),
            full_path: "/115/Movies/Movie.mkv".into(),
            size: 50 * 1024 * 1024,
            is_dir: false,
            cloud_api: None,
        });
        let server = MockServer::start(state.clone()).await;
        let cfg = CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            enable_playback_prefetch: true,
            ..Default::default()
        };
        let client = CloudDriveClient::new(cfg.clone()).unwrap();
        let svc = PlaybackPrefetchService::new();

        let key = PlaybackInstanceKey::new("sess-1", None);
        let path = "/CloudNAS/115/Movies/Movie.mkv";
        svc.on_playback_start(&client, &cfg, key.clone(), path)
            .await;
        // A duplicate Playing can fail to resolve. Stop must still release the
        // live reader previously attached to this same playback instance.
        state.files.lock().unwrap().clear();
        svc.on_playback_start(&client, &cfg, key.clone(), path)
            .await;

        assert!(
            state.cancelled_prefetches.lock().unwrap().is_empty(),
            "duplicate Playing for same file must not cancel active prefetch"
        );
        assert!(
            state.closed_readers.lock().unwrap().is_empty(),
            "duplicate Playing for same file must not close active reader mid-stream"
        );
        svc.on_playback_stopped(Some(&client), &key, Some(path))
            .await;
        assert_eq!(
            state.closed_readers.lock().unwrap().as_slice(),
            &["/115/Movies/Movie.mkv"]
        );
    }

    #[test]
    fn direct_markers_enforce_path_length_traversal_and_lru_bounds() {
        let svc = PlaybackPrefetchService::new();

        // Reject traversal and oversized paths.
        assert!(
            svc.begin_mark_direct("s1", "/media/../etc/passwd", true)
                .is_err()
        );
        let huge = format!("/media/{}", "a".repeat(MAX_DIRECT_PATH_BYTES + 1));
        assert!(svc.begin_mark_direct("s1", &huge, true).is_err());

        // Per-session LRU eviction keeps recently-used paths and bounds session size.
        let mut state = PrefetchState::default();
        let now = Instant::now();
        state.insert_direct_bounded("s1", "/media/a.mkv".into(), now, 2, 4);
        state.insert_direct_bounded("s1", "/media/b.mkv".into(), now, 2, 4);
        // Touch a.mkv so b.mkv becomes the LRU victim for session s1.
        assert!(state.is_direct("s1", "/media/a.mkv", now));
        state.insert_direct_bounded("s1", "/media/c.mkv".into(), now, 2, 4);
        assert_eq!(state.direct.len(), 2);
        assert!(state.is_direct("s1", "/media/a.mkv", now));
        assert!(state.is_direct("s1", "/media/c.mkv", now));
        assert!(!state.is_direct("s1", "/media/b.mkv", now));

        // Global LRU cap across sessions evicts globally oldest entry.
        state.insert_direct_bounded("s2", "/media/d.mkv".into(), now, 2, 3);
        assert_eq!(state.direct.len(), 3);
        state.insert_direct_bounded("s3", "/media/e.mkv".into(), now, 2, 3);
        assert_eq!(state.direct.len(), 3);
        assert!(state.is_direct("s3", "/media/e.mkv", now));

        // Recent entries are bounded in byte length cleanly on UTF-8 boundaries.
        let long_cjk = "测试路径".repeat(300);
        state.record(long_cjk);
        let entry = state.recent.back().unwrap();
        assert!(entry.len() <= MAX_RECENT_ENTRY_BYTES + 16);
        assert!(entry.ends_with("..."));
    }

    #[test]
    fn play_session_id_length_limit_and_instance_lru_eviction_release_only_unreferenced_readers() {
        let exact = "a".repeat(MAX_PLAY_SESSION_ID_BYTES);
        let oversized = "a".repeat(MAX_PLAY_SESSION_ID_BYTES + 1);
        assert!(PlaybackInstanceKey::try_new("s1", Some(&exact)).is_some());
        assert!(PlaybackInstanceKey::try_new("s1", Some(&oversized)).is_none());
        assert!(PlaybackInstanceKey::try_new("", Some("p1")).is_none());
        assert!(PlaybackInstanceKey::try_new("s1", None).is_some());

        let svc = PlaybackPrefetchService::new();
        let cfg = CloudDriveConfig {
            enable_playback_prefetch: true,
            ..Default::default()
        };
        assert!(
            svc.begin_start(
                &cfg,
                PlaybackInstanceKey::new("s1", Some(&oversized)),
                "/CloudNAS/movie.mkv"
            )
            .is_none()
        );
        assert!(
            svc.begin_progress(
                &cfg,
                PlaybackInstanceKey::new("s1", Some(&oversized)),
                "/CloudNAS/movie.mkv",
                50,
                Some(100)
            )
            .is_none()
        );
        assert!(svc.state.lock().unwrap().instances.is_empty());

        // Per-session and global LRU eviction ordered by oldest `last_seen`.
        let mut state = PrefetchState::default();
        let t0 = Instant::now();
        let k1 = PlaybackInstanceKey::new("s1", Some("p1"));
        let k2 = PlaybackInstanceKey::new("s1", Some("p2"));
        let k3 = PlaybackInstanceKey::new("s1", Some("p3"));
        let k4 = PlaybackInstanceKey::new("s2", Some("p4"));
        let k5 = PlaybackInstanceKey::new("s3", Some("p5"));

        assert!(state.touch_instance_bounded(&k1, "/a", t0, 2, 3).is_empty());
        state.instances.get_mut(&k1).unwrap().cloud_path = Some("/cloud/a".into());
        assert!(
            state
                .touch_instance_bounded(&k2, "/b", t0 + Duration::from_secs(1), 2, 3)
                .is_empty()
        );
        state.instances.get_mut(&k2).unwrap().cloud_path = Some("/cloud/b".into());
        // Refresh k1 so k2 becomes the oldest in session s1.
        assert!(
            state
                .touch_instance_bounded(&k1, "/a", t0 + Duration::from_secs(2), 2, 3)
                .is_empty()
        );
        let evicted = state.touch_instance_bounded(&k3, "/c", t0 + Duration::from_secs(3), 2, 3);
        assert_eq!(evicted, vec!["/cloud/b".to_string()]);
        assert_eq!(state.instances.len(), 2);
        assert!(state.instances.contains_key(&k1) && state.instances.contains_key(&k3));
        state.instances.get_mut(&k3).unwrap().cloud_path = Some("/cloud/c".into());

        // Session s2 also references `/cloud/a`, filling global capacity (3).
        assert!(
            state
                .touch_instance_bounded(&k4, "/a", t0 + Duration::from_secs(4), 2, 3)
                .is_empty()
        );
        state.instances.get_mut(&k4).unwrap().cloud_path = Some("/cloud/a".into());
        // Adding s3/p5 evicts globally oldest (s1/p1), but `/cloud/a` is still held by s2/p4.
        let shared_evict =
            state.touch_instance_bounded(&k5, "/d", t0 + Duration::from_secs(5), 2, 3);
        assert!(shared_evict.is_empty());
        assert!(!state.instances.contains_key(&k1));
        assert_eq!(state.instances.len(), 3);
    }

    #[tokio::test]
    async fn per_session_eviction_closes_evicted_reader_on_clouddrive() {
        let state = base_state();
        state.files.lock().unwrap().push(MockCloudFile {
            name: "New.mkv".into(),
            full_path: "/115/Movies/New.mkv".into(),
            size: 50 * 1024 * 1024,
            is_dir: false,
            cloud_api: None,
        });
        let server = MockServer::start(state.clone()).await;
        let cfg = CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            enable_playback_prefetch: true,
            ..Default::default()
        };
        let client = CloudDriveClient::new(cfg.clone()).unwrap();
        let svc = PlaybackPrefetchService::new();

        {
            let mut guard = svc.state.lock().unwrap();
            let base = Instant::now();
            for i in 0..MAX_INSTANCES_PER_SESSION {
                let key = PlaybackInstanceKey::new("s1", Some(&format!("p-{i}")));
                let path = format!("/CloudNAS/115/Movies/Old-{i}.mkv");
                let at = base + Duration::from_secs(i as u64);
                guard.touch_instance(&key, &path, at);
                guard.instances.get_mut(&key).unwrap().cloud_path =
                    Some(format!("/115/Movies/Old-{i}.mkv"));
            }
            assert_eq!(guard.instances.len(), MAX_INSTANCES_PER_SESSION);
        }

        let incoming = PlaybackInstanceKey::new("s1", Some("p-new"));
        svc.on_playback_start(&client, &cfg, incoming, "/CloudNAS/115/Movies/New.mkv")
            .await;

        assert_eq!(
            svc.state.lock().unwrap().instances.len(),
            MAX_INSTANCES_PER_SESSION
        );
        assert_eq!(
            state.closed_readers.lock().unwrap().as_slice(),
            &["/115/Movies/Old-0.mkv".to_string()]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn prefetch_activity_notify_and_next_stale_deadline_enable_zero_wakeup_idle_sweep() {
        let service = crate::CloudDriveService::new(CloudDriveConfig::default());
        let notify = service.prefetch_activity_notify();

        // Unconfigured / prefetch disabled -> None.
        assert!(service.next_stale_prefetch_deadline().is_none());

        // Reconfiguring fires `prefetch_activity_notify` even across server swaps.
        let woken = notify.notified();
        tokio::pin!(woken);
        woken.as_mut().enable();
        let cfg = CloudDriveConfig {
            cloud_drive_url: "http://127.0.0.1:19798".into(),
            api_token: "tok-1".into(),
            enable_playback_prefetch: true,
            ..Default::default()
        };
        service.reconfigure(cfg.clone());
        woken.await;
        // Still empty tables -> None (0 idle wakeups).
        assert!(service.next_stale_prefetch_deadline().is_none());

        // Inserting a direct marker notifies activity and sets deadline = t0 + DIRECT_TTL (12h).
        let t0 = Instant::now();
        let woken_direct = notify.notified();
        tokio::pin!(woken_direct);
        woken_direct.as_mut().enable();
        assert!(
            service
                .mark_direct("sess-direct", "/media/a.mkv", true)
                .accepted
        );
        woken_direct.await;
        assert_eq!(
            service.next_stale_prefetch_deadline(),
            Some(t0 + DIRECT_TTL)
        );

        // Inserting a playback instance (2h STALE_SESSION_TTL < 12h DIRECT_TTL) shortens
        // the earliest deadline and fires `prefetch_activity_notify`.
        tokio::time::advance(Duration::from_secs(10)).await;
        let t1 = Instant::now();
        let woken_inst = notify.notified();
        tokio::pin!(woken_inst);
        woken_inst.as_mut().enable();
        let _ = service.snapshot().prefetch.begin_start(
            &cfg,
            PlaybackInstanceKey::new("sess-play", Some("p1")),
            "/media/b.mkv",
        );
        woken_inst.await;
        assert_eq!(
            service.next_stale_prefetch_deadline(),
            Some(t1 + STALE_SESSION_TTL)
        );

        // Advance to exact instance expiry -> sweep clears the instance, leaving direct deadline.
        tokio::time::advance(STALE_SESSION_TTL).await;
        service.sweep_stale_prefetch_sessions().await;
        assert_eq!(
            service.next_stale_prefetch_deadline(),
            Some(t0 + DIRECT_TTL)
        );

        // Advance to exact direct expiry -> sweep clears direct, returning None (idle suspension).
        let remaining = (t0 + DIRECT_TTL).saturating_duration_since(Instant::now());
        tokio::time::advance(remaining).await;
        service.sweep_stale_prefetch_sessions().await;
        assert!(service.next_stale_prefetch_deadline().is_none());
    }
}
