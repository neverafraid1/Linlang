//! Remote image fetch, verification and storage share one process-wide budget.
use super::assets::ImageOwner;
use super::scheduler::{ImageRenderPermit, ImageRenderScheduler, RenderBucket};
use crate::{
    AppError, AppResult,
    http_client::{HttpClientSnapshot, ProxyHttpClientCache},
    image_store::{
        ImageDimensions, ImageInput, ImageStore, ImageStoreContext, canonical_image_type,
        save_image_bytes_inner, save_uploaded_image_bytes,
    },
    runtime::RuntimeConfigStore,
};
use emby_core::{
    concurrency::{InflightClaimSet, InflightGuard, KeyedAsyncLocks},
    config::{MAX_IMAGE_RENDER_CONCURRENCY, default_image_render_concurrency},
};
use futures_util::StreamExt;
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    net::{IpAddr, SocketAddr},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime},
};
use tokio::sync::Mutex;
use uuid::Uuid;

const MAX_REMOTE_IMAGE_BYTES: usize = 32 * 1024 * 1024;
const MAX_REMOTE_IMAGE_REDIRECTS: usize = 5;
pub const EXTERNAL_ARTWORK_CACHE_TTL: Duration = Duration::from_secs(24 * 60 * 60);
pub const EXTERNAL_ARTWORK_CACHE_MAX_BYTES: u64 = 256 * 1024 * 1024;
const EXTERNAL_ARTWORK_CACHE_MAX_ENTRIES: usize = 2048;
const EXTERNAL_ARTWORK_CLOCK_SKEW_TOLERANCE: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy)]
pub struct ExternalArtworkCachePolicy {
    pub ttl: Duration,
    pub max_bytes: u64,
}

impl Default for ExternalArtworkCachePolicy {
    fn default() -> Self {
        Self {
            ttl: EXTERNAL_ARTWORK_CACHE_TTL,
            max_bytes: EXTERNAL_ARTWORK_CACHE_MAX_BYTES,
        }
    }
}

#[derive(Debug, Clone)]
pub struct CachedExternalArtwork {
    pub path: PathBuf,
    pub mime: &'static str,
    pub content_tag: String,
    pub dimensions: Option<(u32, u32)>,
}

#[derive(Debug, Clone)]
pub enum ExternalArtworkSource {
    File(CachedExternalArtwork),
    Memory {
        bytes: bytes::Bytes,
        mime: &'static str,
        content_tag: String,
        dimensions: Option<(u32, u32)>,
    },
}

#[derive(Debug, Clone)]
pub enum ExternalArtworkFetchOutcome {
    Ready(ExternalArtworkSource),
    UpstreamError { status: u16 },
    InvalidImage,
}

#[derive(Debug, Clone)]
struct ExternalArtworkEntry {
    mime: &'static str,
    content_tag: String,
    dimensions: Option<(u32, u32)>,
    modified: SystemTime,
    size: u64,
    last_access: SystemTime,
}

#[derive(Default)]
struct ExternalArtworkCache {
    entries: std::sync::Mutex<HashMap<String, ExternalArtworkEntry>>,
    #[cfg(test)]
    cold_reads: std::sync::atomic::AtomicUsize,
    /// Short-lived lock used only inside `spawn_blocking` while pruning the
    /// cache directory so concurrent writers for distinct URLs do not race.
    prune_lock: Arc<std::sync::Mutex<()>>,
}

impl ExternalArtworkCache {
    fn get(&self, key: &str, now: SystemTime) -> Option<ExternalArtworkEntry> {
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let entry = entries.get_mut(key)?;
        entry.last_access = now;
        Some(entry.clone())
    }

    fn insert(&self, key: String, entry: ExternalArtworkEntry) {
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if entries.len() >= EXTERNAL_ARTWORK_CACHE_MAX_ENTRIES
            && !entries.contains_key(&key)
            && let Some(oldest_key) = entries
                .iter()
                .min_by_key(|(_, value)| value.last_access)
                .map(|(k, _)| k.clone())
        {
            entries.remove(&oldest_key);
        }
        entries.insert(key, entry);
    }

    fn remove_if_current(&self, key: &str, tag: &str) {
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if entries
            .get(key)
            .is_some_and(|entry| entry.content_tag == tag)
        {
            entries.remove(key);
        }
    }

    fn remove_many(&self, keys: &[String]) {
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for stem in keys {
            if let Some((key, tag)) = stem.split_once('.')
                && entries
                    .get(key)
                    .is_some_and(|entry| entry.content_tag == tag)
            {
                entries.remove(key);
            }
        }
    }
}

#[derive(Clone)]
pub struct RemoteImages {
    pub store: ImageStore,
    runtime_config: Arc<RuntimeConfigStore>,
    remote_image_download_pending: Arc<InflightClaimSet<String>>,
    remote_image_download_locks: Arc<KeyedAsyncLocks<String>>,
    image_render_scheduler: Arc<ImageRenderScheduler>,
    remote_image_download_semaphore: Arc<tokio::sync::Semaphore>,
    image_http_client: Arc<ProxyHttpClientCache>,
    external_cache: Arc<ExternalArtworkCache>,
}
impl crate::runtime::ServiceFactory {
    pub fn remote_images(&self) -> RemoteImages {
        RemoteImages {
            store: self.image_store(),
            runtime_config: self.runtime_config.clone(),
            remote_image_download_pending: Arc::new(InflightClaimSet::new()),
            remote_image_download_locks: Arc::default(),
            image_render_scheduler: Arc::new(ImageRenderScheduler::new(
                default_image_render_concurrency(),
            )),
            remote_image_download_semaphore: Arc::new(tokio::sync::Semaphore::new(4)),
            image_http_client: Arc::new(ProxyHttpClientCache::new()),
            external_cache: Arc::default(),
        }
    }
}
impl ImageStoreContext for RemoteImages {
    fn store(&self) -> ImageStore {
        self.store.clone()
    }
    async fn validate_image(&self, body: bytes::Bytes) -> AppResult<ImageDimensions> {
        let permit = self.acquire_image_render_permit().await?;
        crate::image_store::validate_and_measure_image(body, permit).await
    }
}
impl RemoteImages {
    pub fn try_claim_remote_image_download(&self, key: String) -> Option<InflightGuard<String>> {
        self.remote_image_download_pending.try_claim(key)
    }
    pub fn remote_image_download_lock(&self, cache_key: String) -> Arc<Mutex<()>> {
        self.remote_image_download_locks.lock_for(cache_key)
    }

    pub async fn acquire_image_render_permit(&self) -> crate::AppResult<ImageRenderPermit> {
        self.image_render_scheduler
            .acquire(RenderBucket::InternalValidation)
            .await
    }

    pub async fn acquire_image_render_permit_for_bucket(
        &self,
        bucket: RenderBucket,
    ) -> crate::AppResult<ImageRenderPermit> {
        self.image_render_scheduler.acquire(bucket).await
    }

    pub async fn acquire_image_render_permit_for_user(
        &self,
        user_id: Uuid,
    ) -> crate::AppResult<ImageRenderPermit> {
        self.image_render_scheduler
            .acquire(RenderBucket::Authenticated(user_id))
            .await
    }

    pub async fn acquire_remote_image_download_permit(
        &self,
    ) -> AppResult<tokio::sync::SemaphorePermit<'_>> {
        self.remote_image_download_semaphore
            .acquire()
            .await
            .map_err(|_| AppError::ServiceUnavailable("远程图片下载并发队列暂不可用".into()))
    }

    pub fn set_image_render_concurrency(&self, limit: usize) {
        self.image_render_scheduler
            .set_max_concurrent(limit.clamp(1, MAX_IMAGE_RENDER_CONCURRENCY));
    }

    pub async fn image_http_client_snapshot(&self) -> AppResult<HttpClientSnapshot> {
        // Redirects are followed by the image route only after every target
        // has passed the same SSRF checks as the original URL. Direct mode
        // disables implicit environment proxies and installs a validating DNS
        // resolver so connection establishment uses the exact validated IPs.
        self.image_http_client
            .get_or_build_snapshot(&self.runtime_config, |mut builder, has_proxy| {
                builder = builder
                    .timeout(Duration::from_secs(60))
                    .redirect(reqwest::redirect::Policy::none());
                if !has_proxy {
                    builder = builder
                        .no_proxy()
                        .dns_resolver(Arc::new(ValidatingDnsResolver));
                }
                builder
            })
            .await
            .map_err(crate::AppError::from)
    }

    pub async fn image_http_client(&self) -> AppResult<reqwest::Client> {
        self.image_http_client_snapshot()
            .await
            .map(|snapshot| snapshot.client)
    }
}
pub enum ImageChange {
    Upload {
        index: Option<i32>,
        body: bytes::Bytes,
    },
    Refresh {
        url: String,
        tmdb_id: String,
        replace: bool,
    },
    Download {
        index: Option<i32>,
        url: String,
    },
    Delete {
        index: Option<i32>,
    },
    Reorder {
        from: i32,
        to: i32,
    },
}

// Append, deletion with compaction, and reorder can all affect more than one
// slot. Serialize just one owner's image kind, never unrelated kinds or owners.
fn image_change_key(owner: ImageOwner, kind: &str) -> String {
    format!("image:{}:{}:{kind}", owner.storage_type, owner.storage_id)
}

impl RemoteImages {
    /// Called inside the mutation owner, including detached metadata downloads.
    pub(crate) async fn change(
        &self,
        owner: ImageOwner,
        kind: &str,
        action: ImageChange,
        public_id: Option<i64>,
    ) -> AppResult<()> {
        let kind = canonical_image_type(kind);
        let lock = self.remote_image_download_lock(image_change_key(owner, &kind));
        let _guard = lock.lock().await;
        let ImageOwner {
            storage_type,
            storage_id,
        } = owner;
        match action {
            ImageChange::Upload { index, body } => {
                save_uploaded_image_bytes(self, storage_type, storage_id, &kind, index, body, None)
                    .await?;
            }
            ImageChange::Download { index, url } => {
                save_remote_image(self, storage_type, storage_id, &kind, index, &url, None).await?;
            }
            ImageChange::Refresh {
                url,
                tmdb_id,
                replace,
            } => {
                save_remote_image(
                    self,
                    storage_type,
                    storage_id,
                    &kind,
                    Some(0),
                    &url,
                    Some((tmdb_id, replace)),
                )
                .await?;
            }
            ImageChange::Delete { index } => {
                crate::image_store::delete_image_rows(
                    &self.store,
                    storage_type,
                    storage_id,
                    &kind,
                    index,
                )
                .await?;
            }
            ImageChange::Reorder { from, to } => {
                if !emby_db::repo::images::swap_owner_image_index(
                    &self.store.db,
                    storage_type,
                    storage_id,
                    &kind,
                    from,
                    to,
                )
                .await?
                {
                    return Err(AppError::NotFound("Image not found".into()));
                }
                self.store.media_cache.invalidate_media_read_cache().await;
            }
        }
        if storage_type == "Genre" && kind == "Primary" {
            emby_catalog::taxonomy::clear_genre_auto_primary(&self.store.db, storage_id).await?;
        }
        if let Some(id) = public_id {
            self.store.broadcast_image_change(id);
        }
        Ok(())
    }
}

async fn save_remote_image(
    state: &RemoteImages,
    owner_type: &'static str,
    owner_id: i64,
    canonical_type: &str,
    index: Option<i32>,
    url: &str,
    collection_refresh: Option<(String, bool)>,
) -> AppResult<()> {
    let _permit = state.acquire_remote_image_download_permit().await?;
    let response = send_remote_image_request(state, reqwest::Method::GET, url).await?;
    if !response.status().is_success() {
        return Err(AppError::RemoteImageGateway(format!(
            "远程图片服务器返回 HTTP {}",
            response.status()
        )));
    }
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let bytes = read_remote_image_bytes(response).await?.into();
    let input = if let Some((tmdb_id, replace)) = collection_refresh {
        ImageInput::Scraped {
            bytes,
            provider_ids: serde_json::json!({"Tmdb":tmdb_id}),
            replace,
        }
    } else {
        ImageInput::Upload(bytes)
    };
    save_image_bytes_inner(
        state,
        owner_type,
        owner_id,
        canonical_type,
        index,
        input,
        content_type.as_deref(),
    )
    .await
    .map(|_| ())
}

#[derive(Debug)]
pub(super) struct DisallowedRemoteAddressError(String);

impl std::fmt::Display for DisallowedRemoteAddressError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for DisallowedRemoteAddressError {}

fn find_disallowed_remote_address_error<'a>(
    error: &'a (dyn std::error::Error + 'static),
) -> Option<&'a DisallowedRemoteAddressError> {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(err) = current {
        if let Some(found) = err.downcast_ref::<DisallowedRemoteAddressError>() {
            return Some(found);
        }
        current = err.source();
    }
    None
}

fn strip_ipv6_brackets(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host)
}

fn validate_remote_hostname(bare_host: &str) -> Result<(), DisallowedRemoteAddressError> {
    let synthetic_url = if bare_host.contains(':') {
        format!("http://[{bare_host}]/")
    } else {
        format!("http://{bare_host}/")
    };
    emby_core::outbound::validate_public_http_url(&synthetic_url).map_err(|_| {
        DisallowedRemoteAddressError("Image URL resolves to a private or reserved address".into())
    })?;
    Ok(())
}

pub(super) fn validate_resolved_addrs(
    addrs: impl IntoIterator<Item = SocketAddr>,
) -> Result<Vec<SocketAddr>, DisallowedRemoteAddressError> {
    let mut validated = Vec::new();
    for addr in addrs {
        if !is_public_ip(addr.ip()) {
            return Err(DisallowedRemoteAddressError(
                "Image URL resolves to a private or reserved address".into(),
            ));
        }
        validated.push(addr);
    }
    if validated.is_empty() {
        return Err(DisallowedRemoteAddressError(
            "Image host resolved to no addresses".into(),
        ));
    }
    Ok(validated)
}

async fn resolve_and_validate_host(
    host: &str,
) -> Result<Vec<SocketAddr>, Box<dyn std::error::Error + Send + Sync>> {
    let bare_host = strip_ipv6_brackets(host);
    validate_remote_hostname(bare_host)
        .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)?;
    if let Ok(ip) = bare_host.parse::<IpAddr>() {
        return validate_resolved_addrs([SocketAddr::new(ip, 0)])
            .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>);
    }
    let resolved = tokio::net::lookup_host((bare_host, 0)).await?;
    validate_resolved_addrs(resolved)
        .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)
}

struct ValidatingDnsResolver;

impl reqwest::dns::Resolve for ValidatingDnsResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_owned();
        Box::pin(async move {
            let validated = resolve_and_validate_host(&host).await?;
            let addrs: reqwest::dns::Addrs = Box::new(validated.into_iter());
            Ok(addrs)
        })
    }
}

fn remote_image_request_error(error: reqwest::Error) -> AppError {
    if let Some(disallowed) = find_disallowed_remote_address_error(&error) {
        return AppError::ValidationError(disallowed.0.clone());
    }
    let reason = if error.is_timeout() {
        AppError::RemoteImageTimeout
    } else if error.is_connect() {
        AppError::RemoteImageGateway("无法连接远程图片服务器".into())
    } else {
        AppError::RemoteImageGateway("远程图片传输失败".into())
    };
    tracing::warn!(error = %error.without_url(), "Remote image request failed");
    reason
}
pub async fn read_remote_image_bytes(resp: reqwest::Response) -> AppResult<Vec<u8>> {
    if resp
        .content_length()
        .is_some_and(|length| length > MAX_REMOTE_IMAGE_BYTES as u64)
    {
        return Err(AppError::ValidationError(format!(
            "Remote image exceeds the {MAX_REMOTE_IMAGE_BYTES}-byte limit"
        )));
    }

    let mut stream = resp.bytes_stream();
    let mut body = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(remote_image_request_error)?;
        if body.len().saturating_add(chunk.len()) > MAX_REMOTE_IMAGE_BYTES {
            return Err(AppError::ValidationError(format!(
                "Remote image exceeds the {MAX_REMOTE_IMAGE_BYTES}-byte limit"
            )));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// Fetch remote artwork without allowing it to become a tunnel into the
/// server's loopback, LAN, container network, or cloud metadata endpoints.
/// Redirects are deliberately handled here so every hop is revalidated.
pub async fn send_remote_image_request(
    state: &RemoteImages,
    method: reqwest::Method,
    url: &str,
) -> AppResult<reqwest::Response> {
    let snapshot = state.image_http_client_snapshot().await?;
    let mut current = reqwest::Url::parse(url)
        .map_err(|error| AppError::ValidationError(format!("Invalid image URL: {error}")))?;
    for redirect_count in 0..=MAX_REMOTE_IMAGE_REDIRECTS {
        validate_remote_image_url(&current, snapshot.has_proxy)?;
        let response = snapshot
            .client
            .request(method.clone(), current.clone())
            .send()
            .await
            .map_err(remote_image_request_error)?;
        if !matches!(response.status().as_u16(), 301 | 302 | 303 | 307 | 308) {
            return Ok(response);
        }
        if redirect_count == MAX_REMOTE_IMAGE_REDIRECTS {
            return Err(AppError::ValidationError(
                "Remote image has too many redirects".into(),
            ));
        }
        let location = response
            .headers()
            .get(reqwest::header::LOCATION)
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| {
                AppError::ValidationError("Remote image redirect has no valid Location".into())
            })?;
        current = current.join(location).map_err(|error| {
            AppError::ValidationError(format!("Invalid remote image redirect: {error}"))
        })?;
    }
    unreachable!("redirect loop has a bounded return path")
}

pub(super) fn validate_remote_image_url(url: &reqwest::Url, _has_proxy: bool) -> AppResult<()> {
    emby_core::outbound::validate_public_http_url(url.as_str())
        .map_err(|reason| AppError::ValidationError(format!("Image URL {reason}")))?;
    // In explicit proxy mode, domain DNS happens on the proxy side while all
    // literal private/metadata IPs, cloud IMDS hostnames, single-label internal
    // hosts, and local domains are blocked above.
    // In direct mode, `ValidatingDnsResolver` performs the single DNS lookup
    // at connect time and returns only validated `SocketAddr`s, eliminating
    // DNS-rebinding TOCTOU between check and connect.
    Ok(())
}

pub fn has_raster_image_signature(body: &[u8]) -> bool {
    body.starts_with(&[0xff, 0xd8, 0xff])
        || body.starts_with(&[0x89, b'P', b'N', b'G'])
        || body.starts_with(b"GIF8")
        || (body.starts_with(b"RIFF") && body.get(8..12) == Some(b"WEBP"))
        || body.starts_with(b"BM")
}

pub fn external_artwork_cache_dir(cache_dir: &Path) -> PathBuf {
    // Keep external virtual artwork outside `cache_dir/images` so DB-backed
    // image mount verification and orphaned-image cleanup do not scan or prune it.
    cache_dir.join("external-artwork")
}

fn external_artwork_url_hash(url: &str) -> String {
    hex::encode(Sha256::digest(url.as_bytes()))
}

fn external_artwork_content_tag(url_hash: &str, bytes: &[u8]) -> String {
    let content_hash = hex::encode(Sha256::digest(bytes));
    format!("ext-{}-{content_hash}", &url_hash[..12])
}

// A path handed to the original stream, header probe or renderer must identify
// the same bytes across every open, even after the URL has been refreshed.
fn external_artwork_cache_path(cache_dir: &Path, url_hash: &str, tag: &str) -> PathBuf {
    external_artwork_cache_dir(cache_dir).join(format!("{url_hash}.{tag}.img"))
}

// runtime-guard: allow-blocking(spawn_blocking-external-artwork-cache)
fn discover_external_artwork(
    cache_dir: &Path,
    url_hash: &str,
) -> Option<(PathBuf, SystemTime, u64)> {
    let dir = std::fs::read_dir(external_artwork_cache_dir(cache_dir)).ok()?;
    let prefix = format!("{url_hash}.ext-");
    let mut newest = None;
    for entry in dir.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if !name.starts_with(&prefix) || !name.ends_with(".img") {
            continue;
        }
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if !meta.is_file() || !(1..=MAX_REMOTE_IMAGE_BYTES as u64).contains(&meta.len()) {
            continue;
        }
        let modified = meta.modified().ok()?;
        if newest.as_ref().is_none_or(|&(_, time, _)| modified > time) {
            newest = Some((entry.path(), modified, meta.len()));
        }
    }
    newest
}

fn is_external_cache_fresh(modified: SystemTime, now: SystemTime, ttl: Duration) -> bool {
    if ttl.is_zero() {
        return false;
    }
    match now.duration_since(modified) {
        Ok(age) => age < ttl,
        Err(skew) => skew.duration() <= EXTERNAL_ARTWORK_CLOCK_SKEW_TOLERANCE,
    }
}

#[derive(Clone)]
struct ValidatedExternalArtwork {
    bytes: bytes::Bytes,
    mime: &'static str,
    content_tag: String,
    dimensions: Option<(u32, u32)>,
}

enum ValidatedFetch {
    Ready(ValidatedExternalArtwork),
    UpstreamError { status: u16 },
    InvalidImage,
}

// runtime-guard: allow-blocking(spawn_blocking-external-artwork-cache)
fn persist_external_artwork_blocking(
    cache: &ExternalArtworkCache,
    dir: &Path,
    final_path: &Path,
    url_hash: String,
    validated: ValidatedExternalArtwork,
    policy: ExternalArtworkCachePolicy,
    now: SystemTime,
) -> std::io::Result<()> {
    use std::io::Write;

    std::fs::create_dir_all(dir)?;
    let temp_path = dir.join(format!(".{url_hash}.{}.tmp", Uuid::new_v4().simple()));
    let mut file = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&temp_path)?;
    let mut temp_guard = crate::temp_file::TempFileGuard::new(temp_path.clone());
    file.write_all(&validated.bytes)?;
    file.flush()?;
    drop(file);
    // Serialize rename, metadata stat, eviction, and in-memory index update
    // under `prune_lock` so a concurrent writer cannot delete `final_path`
    // before its entry is published or leave a phantom index entry behind.
    let _prune_guard = cache
        .prune_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    std::fs::rename(&temp_path, final_path)?;
    temp_guard.disarm();
    let meta = std::fs::metadata(final_path)?;
    let modified = meta.modified().unwrap_or(now);
    let size = meta.len();
    let evicted_keys = prune_external_artwork_dir_locked(dir, final_path, policy, now);
    if !evicted_keys.is_empty() {
        cache.remove_many(&evicted_keys);
    }
    cache.insert(
        url_hash,
        ExternalArtworkEntry {
            mime: validated.mime,
            content_tag: validated.content_tag,
            dimensions: validated.dimensions,
            modified,
            size,
            last_access: now,
        },
    );
    Ok(())
}

// runtime-guard: allow-blocking(spawn_blocking-external-artwork-cache)
fn prune_external_artwork_dir_locked(
    dir: &Path,
    keep_path: &Path,
    policy: ExternalArtworkCachePolicy,
    now: SystemTime,
) -> Vec<String> {
    let Ok(read_dir) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let current_key = keep_path
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(|name| name.split('.').next());
    let mut retained: Vec<(SystemTime, PathBuf, String, u64)> = Vec::new();
    let mut total_bytes: u64 = 0;
    let mut evicted_keys = Vec::new();
    for entry in read_dir.flatten() {
        let path = entry.path();
        let Some(stem) = path
            .file_name()
            .and_then(|name| name.to_str())
            .filter(|name| !name.starts_with('.'))
            .and_then(|name| name.strip_suffix(".img"))
        else {
            continue;
        };
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if !meta.is_file() {
            continue;
        }
        let len = meta.len();
        let modified = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
        let key = stem.split_once('.').map_or(stem, |(key, _)| key);
        if path != keep_path
            && (Some(key) == current_key || !is_external_cache_fresh(modified, now, policy.ttl))
            && std::fs::remove_file(&path).is_ok()
        {
            evicted_keys.push(stem.to_owned());
            continue;
        }
        total_bytes = total_bytes.saturating_add(len);
        if path != keep_path {
            let key = stem.to_owned();
            retained.push((modified, path, key, len));
        }
    }
    if total_bytes > policy.max_bytes {
        retained.sort_by_key(|(modified, _, _, _)| *modified);
        for (_, path, key, len) in retained {
            if total_bytes <= policy.max_bytes {
                break;
            }
            if std::fs::remove_file(&path).is_ok() {
                total_bytes = total_bytes.saturating_sub(len);
                evicted_keys.push(key);
            }
        }
    }
    evicted_keys
}

impl RemoteImages {
    pub fn invalidate_external_artwork(&self, url: &str, tag: &str) {
        self.external_cache
            .remove_if_current(&external_artwork_url_hash(url), tag);
    }

    fn indexed_external_artwork(
        &self,
        cache_dir: &Path,
        url_hash: &str,
        policy: ExternalArtworkCachePolicy,
        now: SystemTime,
    ) -> Option<CachedExternalArtwork> {
        let entry = self.external_cache.get(url_hash, now)?;
        if entry.size > policy.max_bytes
            || !is_external_cache_fresh(entry.modified, now, policy.ttl)
        {
            return None;
        }
        Some(CachedExternalArtwork {
            path: external_artwork_cache_path(cache_dir, url_hash, &entry.content_tag),
            mime: entry.mime,
            content_tag: entry.content_tag,
            dimensions: entry.dimensions,
        })
    }

    // The blocking worker keeps both the URL guard and the download permit
    // through disk I/O, hashing and index publication even if its waiter drops.
    async fn load_cold_external_artwork(
        &self,
        cache_dir: &Path,
        url_hash: &str,
        policy: ExternalArtworkCachePolicy,
        now: SystemTime,
        guard: tokio::sync::OwnedMutexGuard<()>,
    ) -> AppResult<(
        Option<CachedExternalArtwork>,
        tokio::sync::OwnedMutexGuard<()>,
    )> {
        if policy.ttl.is_zero() || policy.max_bytes == 0 {
            return Ok((None, guard));
        }
        let permit = Arc::clone(&self.remote_image_download_semaphore)
            .acquire_owned()
            .await
            .map_err(|_| AppError::ServiceUnavailable("远程图片下载并发队列暂不可用".into()))?;
        let images = self.clone();
        let dir = cache_dir.to_owned();
        let key = url_hash.to_owned();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let hit = images.read_cached_artwork_blocking(&dir, &key, policy, now);
            (hit, guard)
        })
        .await
        .map_err(|err| {
            AppError::InternalError(format!("External artwork cache worker failed: {err}"))
        })
    }

    // runtime-guard: allow-blocking(spawn_blocking-external-artwork-cache)
    fn read_cached_artwork_blocking(
        &self,
        cache_dir: &Path,
        url_hash: &str,
        policy: ExternalArtworkCachePolicy,
        now: SystemTime,
    ) -> Option<CachedExternalArtwork> {
        use std::io::Read;
        let (path, modified, size) = discover_external_artwork(cache_dir, url_hash)?;
        if size > policy.max_bytes || !is_external_cache_fresh(modified, now, policy.ttl) {
            return None;
        }
        #[cfg(test)]
        self.external_cache
            .cold_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut bytes = Vec::with_capacity(size as usize);
        emby_metadata::images::open_artwork(&path, &[cache_dir.to_owned()])
            .ok()?
            .0
            .take(size + 1)
            .read_to_end(&mut bytes)
            .ok()?;
        if bytes.len() as u64 != size || !has_raster_image_signature(&bytes) {
            return None;
        }
        let content_tag = external_artwork_content_tag(url_hash, &bytes);
        if path != external_artwork_cache_path(cache_dir, url_hash, &content_tag) {
            return None;
        }
        let mime = crate::artwork::format_to_mime(crate::image_store::infer_image_format(&bytes));
        self.external_cache.insert(
            url_hash.to_owned(),
            ExternalArtworkEntry {
                mime,
                content_tag: content_tag.clone(),
                dimensions: None,
                modified,
                size,
                last_access: now,
            },
        );
        Some(CachedExternalArtwork {
            path,
            mime,
            content_tag,
            dimensions: None,
        })
    }

    async fn fetch_validated_external_artwork(
        &self,
        url: &str,
        url_hash: &str,
    ) -> AppResult<ValidatedFetch> {
        let download_permit = self.acquire_remote_image_download_permit().await?;
        let response = send_remote_image_request(self, reqwest::Method::GET, url).await?;
        let status = response.status();
        if !status.is_success() {
            return Ok(ValidatedFetch::UpstreamError {
                status: status.as_u16(),
            });
        }
        let raw_bytes = read_remote_image_bytes(response).await?;
        drop(download_permit);
        if !has_raster_image_signature(&raw_bytes) {
            return Ok(ValidatedFetch::InvalidImage);
        }
        let bytes = bytes::Bytes::from(raw_bytes);
        let (width, height) = match self.validate_image(bytes.clone()).await {
            Ok(dims) => dims,
            Err(AppError::ValidationError(_)) => return Ok(ValidatedFetch::InvalidImage),
            Err(error) => return Err(error),
        };
        let dimensions = width
            .zip(height)
            .filter(|&(w, h)| w > 0 && h > 0)
            .map(|(w, h)| (w as u32, h as u32));
        let mime = crate::artwork::format_to_mime(crate::image_store::infer_image_format(&bytes));
        let content_tag = external_artwork_content_tag(url_hash, &bytes);
        Ok(ValidatedFetch::Ready(ValidatedExternalArtwork {
            bytes,
            mime,
            content_tag,
            dimensions,
        }))
    }

    async fn persist_external_artwork_owned(
        &self,
        cache_dir: &Path,
        url_hash: &str,
        validated: &ValidatedExternalArtwork,
        policy: ExternalArtworkCachePolicy,
        now: SystemTime,
        download_guard: tokio::sync::OwnedMutexGuard<()>,
    ) -> Option<CachedExternalArtwork> {
        let dir = external_artwork_cache_dir(cache_dir);
        let final_path = external_artwork_cache_path(cache_dir, url_hash, &validated.content_tag);
        let cache = Arc::clone(&self.external_cache);
        let persist_item = validated.clone();
        let persist_path = final_path.clone();
        let persist_hash = url_hash.to_owned();

        let persisted: AppResult<bool> = self
            .store
            .jobs
            .run_owned(async move {
                let io_result = tokio::task::spawn_blocking(move || {
                    let _guard = download_guard;
                    persist_external_artwork_blocking(
                        &cache,
                        &dir,
                        &persist_path,
                        persist_hash,
                        persist_item,
                        policy,
                        now,
                    )
                })
                .await;
                match io_result {
                    Ok(Ok(())) => Ok::<bool, AppError>(true),
                    Ok(Err(error)) => {
                        tracing::warn!(%error, "Cannot persist external artwork cache file");
                        Ok::<bool, AppError>(false)
                    }
                    Err(error) => {
                        tracing::warn!(%error, "External artwork cache write task failed");
                        Ok::<bool, AppError>(false)
                    }
                }
            })
            .await;

        matches!(persisted, Ok(true)).then(|| CachedExternalArtwork {
            path: final_path,
            mime: validated.mime,
            content_tag: validated.content_tag.clone(),
            dimensions: validated.dimensions,
        })
    }

    /// Fetch or load an external virtual-item poster/backdrop from the bounded
    /// managed local cache using single-flight deduplication and atomic
    /// `TempFileGuard` writes. Callers MUST complete ACL checks before invoking.
    pub async fn load_or_fetch_external_artwork(
        &self,
        cache_dir: &Path,
        url: &str,
    ) -> AppResult<ExternalArtworkFetchOutcome> {
        self.load_or_fetch_external_artwork_with_policy(
            cache_dir,
            url,
            ExternalArtworkCachePolicy::default(),
            SystemTime::now(),
        )
        .await
    }

    pub async fn load_or_fetch_external_artwork_with_policy(
        &self,
        cache_dir: &Path,
        url: &str,
        policy: ExternalArtworkCachePolicy,
        now: SystemTime,
    ) -> AppResult<ExternalArtworkFetchOutcome> {
        let parsed = reqwest::Url::parse(url)
            .map_err(|error| AppError::ValidationError(format!("Invalid image URL: {error}")))?;
        validate_remote_image_url(&parsed, false)?;

        let url_hash = external_artwork_url_hash(url);
        if let Some(hit) = self.indexed_external_artwork(cache_dir, &url_hash, policy, now) {
            return Ok(ExternalArtworkFetchOutcome::Ready(
                ExternalArtworkSource::File(hit),
            ));
        }

        let lock = self.remote_image_download_lock(format!("external-artwork:{url_hash}"));
        let download_guard = lock.lock_owned().await;

        if let Some(hit) = self.indexed_external_artwork(cache_dir, &url_hash, policy, now) {
            return Ok(ExternalArtworkFetchOutcome::Ready(
                ExternalArtworkSource::File(hit),
            ));
        }

        let (hit, download_guard) = self
            .load_cold_external_artwork(cache_dir, &url_hash, policy, now, download_guard)
            .await?;
        if let Some(hit) = hit {
            return Ok(ExternalArtworkFetchOutcome::Ready(
                ExternalArtworkSource::File(hit),
            ));
        }

        let validated = match self
            .fetch_validated_external_artwork(url, &url_hash)
            .await?
        {
            ValidatedFetch::Ready(item) => item,
            ValidatedFetch::UpstreamError { status } => {
                return Ok(ExternalArtworkFetchOutcome::UpstreamError { status });
            }
            ValidatedFetch::InvalidImage => {
                return Ok(ExternalArtworkFetchOutcome::InvalidImage);
            }
        };

        let can_persist = !policy.ttl.is_zero()
            && policy.max_bytes > 0
            && (validated.bytes.len() as u64) <= policy.max_bytes;
        if can_persist
            && let Some(cached) = self
                .persist_external_artwork_owned(
                    cache_dir,
                    &url_hash,
                    &validated,
                    policy,
                    now,
                    download_guard,
                )
                .await
        {
            return Ok(ExternalArtworkFetchOutcome::Ready(
                ExternalArtworkSource::File(cached),
            ));
        }
        Ok(ExternalArtworkFetchOutcome::Ready(
            ExternalArtworkSource::Memory {
                bytes: validated.bytes,
                mime: validated.mime,
                content_tag: validated.content_tag,
                dimensions: validated.dimensions,
            },
        ))
    }
}

pub(super) fn is_public_ip(address: IpAddr) -> bool {
    emby_core::outbound::is_public_ip(address)
}

#[cfg(test)]
pub(super) fn validate_remote_ip(address: IpAddr) -> AppResult<()> {
    if is_public_ip(address) {
        Ok(())
    } else {
        Err(AppError::ValidationError(
            "Image URL resolves to a private or reserved address".into(),
        ))
    }
}

#[cfg(test)]
mod remote_tests {
    use super::*;

    fn cached_file(outcome: ExternalArtworkFetchOutcome) -> CachedExternalArtwork {
        let ExternalArtworkFetchOutcome::Ready(ExternalArtworkSource::File(file)) = outcome else {
            panic!("expected cached file");
        };
        file
    }

    #[tokio::test]
    async fn cold_read_waits_for_a_permit_and_coalesces() -> AppResult<()> {
        let root = tempfile::tempdir()?;
        let images = crate::runtime::tests::test_state().remote_images();
        let url = "https://example.org/poster.jpg";
        let key = external_artwork_url_hash(url);
        let bytes = b"GIF89a";
        let tag = external_artwork_content_tag(&key, bytes);
        tokio::fs::create_dir_all(external_artwork_cache_dir(root.path())).await?;
        tokio::fs::write(external_artwork_cache_path(root.path(), &key, &tag), bytes).await?;
        let permits = images
            .remote_image_download_semaphore
            .acquire_many(4)
            .await
            .unwrap();
        let first = images.load_or_fetch_external_artwork(root.path(), url);
        let second = images.load_or_fetch_external_artwork(root.path(), url);
        tokio::pin!(first, second);
        assert!(futures_util::poll!(first.as_mut()).is_pending());
        assert!(futures_util::poll!(second.as_mut()).is_pending());
        let lock = images.remote_image_download_lock(format!("external-artwork:{key}"));
        assert!(lock.try_lock().is_err());
        let reads = || {
            images
                .external_cache
                .cold_reads
                .load(std::sync::atomic::Ordering::Relaxed)
        };
        assert_eq!(reads(), 0);
        drop(permits);
        let (first, second) = tokio::join!(first, second);
        assert_eq!(cached_file(first?).content_tag, tag);
        assert_eq!(cached_file(second?).content_tag, tag);
        images.invalidate_external_artwork(url, "obsolete-tag");
        assert_eq!(
            cached_file(
                images
                    .load_or_fetch_external_artwork(root.path(), url)
                    .await?
            )
            .content_tag,
            tag
        );
        assert_eq!(reads(), 1);
        Ok(())
    }

    #[test]
    fn image_change_key_tracks_the_owner_and_canonical_type_across_actions() {
        let owner = ImageOwner {
            storage_type: "Entity",
            storage_id: 42,
        };
        let key = |owner, kind| image_change_key(owner, &canonical_image_type(kind));
        assert_eq!(key(owner, "primary"), key(owner, "PRIMARY"));
        assert_ne!(key(owner, "Primary"), key(owner, "Backdrop"));
        assert_ne!(
            key(owner, "Primary"),
            key(
                ImageOwner {
                    storage_id: 43,
                    ..owner
                },
                "Primary"
            )
        );
        assert_ne!(
            key(owner, "Primary"),
            key(
                ImageOwner {
                    storage_type: "Collection",
                    ..owner
                },
                "Primary"
            )
        );
    }

    #[tokio::test]
    async fn pending_download_owns_the_same_slots_as_upload_delete_and_reorder() {
        let app = crate::runtime::tests::test_state();
        let images = app.remote_images();
        let owner = ImageOwner {
            storage_type: "Entity",
            storage_id: 42,
        };
        let lock = images.remote_image_download_lock(image_change_key(owner, "Backdrop"));
        let _pending = lock.lock().await;
        for action in [
            ImageChange::Download {
                index: None,
                url: String::new(),
            },
            ImageChange::Upload {
                index: Some(1),
                body: bytes::Bytes::new(),
            },
            ImageChange::Delete { index: None },
            ImageChange::Reorder { from: 0, to: 1 },
        ] {
            let mut request = std::pin::pin!(images.change(owner, "backdrop", action, None));
            assert!(futures_util::poll!(&mut request).is_pending());
        }
        assert!(
            images
                .remote_image_download_lock(image_change_key(owner, "Primary"))
                .try_lock()
                .is_ok()
        );
    }

    #[test]
    fn remote_image_ip_filter_blocks_local_and_reserved_networks()
    -> Result<(), Box<dyn std::error::Error>> {
        for address in [
            "127.0.0.1",
            "10.0.0.1",
            "172.16.1.1",
            "192.168.1.1",
            "169.254.169.254",
            "100.64.0.1",
            "192.0.2.1",
            "::1",
            "fd00::1",
            "fe80::1",
            "::ffff:127.0.0.1",
        ] {
            assert!(
                validate_remote_ip(address.parse()?).is_err(),
                "{address} must be rejected"
            );
        }
        Ok(())
    }

    #[test]
    fn remote_image_ip_filter_accepts_public_addresses() -> Result<(), Box<dyn std::error::Error>> {
        for address in ["1.1.1.1", "8.8.8.8", "2606:4700:4700::1111"] {
            assert!(
                validate_remote_ip(address.parse()?).is_ok(),
                "{address} must be accepted"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn remote_image_url_validator_rejects_private_ipv6_literals_even_with_proxy()
    -> Result<(), Box<dyn std::error::Error>> {
        for raw in [
            "http://[::1]/poster.jpg",
            "http://[::ffff:127.0.0.1]/poster.jpg",
            "http://[::ffff:169.254.169.254]/latest/meta-data/",
            "http://[::ffff:0:127.0.0.1]/poster.jpg",
            "http://[::127.0.0.1]/poster.jpg",
            "http://[64:ff9b::10.0.0.1]/poster.jpg",
            "http://[fe80::1]/poster.jpg",
            "http://[fd00::1]/poster.jpg",
            "http://127.0.0.1/poster.jpg",
            "http://169.254.169.254/latest/meta-data/",
            "http://metadata.goog/computeMetadata/v1/",
            "http://metadata.aliyuncs.com/latest/",
            "http://metadata.tencentyun.com/latest/",
            "http://instance-data/latest/",
            "http://postgres:5432/poster.jpg",
            "http://localhost.localdomain/poster.jpg",
        ] {
            let url = reqwest::Url::parse(raw)?;
            assert!(
                validate_remote_image_url(&url, true).is_err(),
                "{raw} must be rejected even when HTTP proxy is configured"
            );
            assert!(
                validate_remote_image_url(&url, false).is_err(),
                "{raw} must be rejected without HTTP proxy"
            );
        }
        Ok(())
    }

    #[test]
    fn validating_dns_resolver_accepts_public_and_fake_ip_and_blocks_private_or_mixed()
    -> Result<(), Box<dyn std::error::Error>> {
        let allowed = validate_resolved_addrs([
            SocketAddr::new("1.1.1.1".parse()?, 0),
            SocketAddr::new("198.18.0.1".parse()?, 0),
            SocketAddr::new("2606:4700:4700::1111".parse()?, 0),
        ])?;
        assert_eq!(allowed.len(), 3);

        // Empty resolution is fail-closed.
        assert!(validate_resolved_addrs(std::iter::empty()).is_err());

        // Every private/mapped/compat/NAT64/metadata IP is rejected, including
        // when mixed alongside a valid public IP.
        let public = SocketAddr::new("1.1.1.1".parse()?, 0);
        for blocked in [
            "127.0.0.1",
            "10.0.0.1",
            "169.254.169.254",
            "::1",
            "::ffff:127.0.0.1",
            "::ffff:169.254.169.254",
            "::ffff:0:127.0.0.1",
            "::127.0.0.1",
            "64:ff9b::10.0.0.1",
            "64:ff9b:1::127.0.0.1",
        ] {
            let bad = SocketAddr::new(blocked.parse()?, 0);
            assert!(
                validate_resolved_addrs([bad]).is_err(),
                "{blocked} must be rejected"
            );
            assert!(
                validate_resolved_addrs([public, bad]).is_err(),
                "mixed public + {blocked} must be rejected fail-closed"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn validating_dns_resolver_rejects_local_hostnames_and_image_snapshot_stays_atomic()
    -> Result<(), Box<dyn std::error::Error>> {
        for host in [
            "localhost",
            "LOCALHOST.",
            "api.localhost",
            "nas.local",
            "metadata.internal",
            "metadata.goog",
            "metadata.aliyuncs.com",
            "postgres",
            "localhost.localdomain",
            "[::1]",
            "127.0.0.1",
        ] {
            let err = resolve_and_validate_host(host).await.unwrap_err();
            assert!(
                find_disallowed_remote_address_error(err.as_ref()).is_some(),
                "{host} must fail with DisallowedRemoteAddressError"
            );
        }

        let app = crate::runtime::tests::test_state();
        let images = app.remote_images();
        assert!(!images.image_http_client_snapshot().await?.has_proxy);
        app.runtime_config.write().await.http_proxy = Some("http://127.0.0.1:8080".into());
        assert!(images.image_http_client_snapshot().await?.has_proxy);
        app.runtime_config.write().await.http_proxy = None;
        assert!(!images.image_http_client_snapshot().await?.has_proxy);
        Ok(())
    }
}
