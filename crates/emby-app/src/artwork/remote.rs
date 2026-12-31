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
use std::{
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::Duration,
};
use tokio::sync::Mutex;
use uuid::Uuid;
const MAX_REMOTE_IMAGE_BYTES: usize = 32 * 1024 * 1024;
const MAX_REMOTE_IMAGE_REDIRECTS: usize = 5;
#[derive(Clone)]
pub struct RemoteImages {
    pub store: ImageStore,
    runtime_config: Arc<RuntimeConfigStore>,
    remote_image_download_pending: Arc<InflightClaimSet<String>>,
    remote_image_download_locks: Arc<KeyedAsyncLocks<String>>,
    image_render_scheduler: Arc<ImageRenderScheduler>,
    remote_image_download_semaphore: Arc<tokio::sync::Semaphore>,
    image_http_client: Arc<ProxyHttpClientCache>,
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
