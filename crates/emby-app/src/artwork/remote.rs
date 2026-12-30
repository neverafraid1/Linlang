//! Remote image fetch, verification and storage share one process-wide budget.
use super::assets::ImageOwner;
use super::scheduler::{ImageRenderPermit, ImageRenderScheduler};
use crate::{
    AppError, AppResult,
    http_client::ProxyHttpClientCache,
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
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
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
        self.image_render_scheduler.acquire(Uuid::nil()).await
    }

    pub async fn acquire_image_render_permit_for_user(
        &self,
        user_id: Uuid,
    ) -> crate::AppResult<ImageRenderPermit> {
        self.image_render_scheduler.acquire(user_id).await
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

    pub async fn image_http_client(&self) -> AppResult<reqwest::Client> {
        // Redirects are followed by the image route only after every target
        // has passed the same SSRF checks as the original URL.
        self.image_http_client
            .get_or_build(&self.runtime_config, |builder| {
                builder
                    .timeout(Duration::from_secs(60))
                    .redirect(reqwest::redirect::Policy::none())
            })
            .await
            .map_err(crate::AppError::from)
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

fn remote_image_request_error(error: reqwest::Error) -> AppError {
    let reason = if error.is_timeout() {
        AppError::RemoteImageTimeout
    } else if error.is_connect() {
        AppError::RemoteImageGateway("无法连接远程图片服务器".into())
    } else {
        AppError::RemoteImageGateway("远程图片传输失败".into())
    };
    tracing::warn!(error=%error.without_url(),"Remote image request failed");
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
    let client = state.image_http_client().await?;
    let has_proxy = state
        .runtime_config
        .read()
        .await
        .http_proxy
        .as_deref()
        .map(str::trim)
        .is_some_and(|value| !value.is_empty());
    let mut current = reqwest::Url::parse(url)
        .map_err(|error| AppError::ValidationError(format!("Invalid image URL: {error}")))?;
    for redirect_count in 0..=MAX_REMOTE_IMAGE_REDIRECTS {
        validate_remote_image_url(&current, has_proxy).await?;
        let response = client
            .request(method.clone(), current.clone())
            .send()
            .await
            .map_err(remote_image_request_error)?;
        if !response.status().is_redirection() {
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

pub(super) async fn validate_remote_image_url(
    url: &reqwest::Url,
    has_proxy: bool,
) -> AppResult<()> {
    if !matches!(url.scheme(), "http" | "https") {
        return Err(AppError::ValidationError(
            "Image URL must use HTTP or HTTPS".into(),
        ));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(AppError::ValidationError(
            "Image URL must not contain credentials".into(),
        ));
    }
    let port = url
        .port_or_known_default()
        .ok_or_else(|| AppError::ValidationError("Image URL has no valid port".into()))?;
    let host = url
        .host_str()
        .ok_or_else(|| AppError::ValidationError("Image URL must contain a host".into()))?;
    // `reqwest::Url::host_str()` wraps IPv6 literals in square brackets (`[::1]`),
    // so strip brackets before `IpAddr` parsing to avoid bypassing IP validation.
    let bare_host = host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host);
    let lower_host = bare_host.trim_end_matches('.').to_ascii_lowercase();
    if lower_host == "localhost"
        || lower_host.ends_with(".localhost")
        || lower_host.ends_with(".local")
        || lower_host.ends_with(".internal")
    {
        return Err(AppError::ValidationError(
            "Image URL resolves to a private or reserved address".into(),
        ));
    }
    if let Ok(address) = bare_host.parse::<IpAddr>() {
        validate_remote_ip(address)
    } else if has_proxy {
        // When an explicit HTTP proxy is configured, domain DNS resolution
        // happens on the proxy side (local DNS may be unreachable or return
        // proxy-side synthetic addresses). Literal private IPs (IPv4 & IPv6)
        // and local hostnames are still blocked above.
        Ok(())
    } else {
        let addresses: Vec<_> = tokio::net::lookup_host((bare_host, port))
            .await
            .map_err(|error| {
                AppError::ValidationError(format!("Cannot resolve image host: {error}"))
            })?
            .collect();
        if addresses.is_empty() {
            return Err(AppError::ValidationError(
                "Image host resolved to no addresses".into(),
            ));
        }
        for address in addresses {
            validate_remote_ip(address.ip())?;
        }
        Ok(())
    }
}

pub(super) fn validate_remote_ip(address: IpAddr) -> AppResult<()> {
    let public = match address {
        IpAddr::V4(address) => is_public_ipv4(address),
        IpAddr::V6(address) => is_public_ipv6(address),
    };
    if public {
        Ok(())
    } else {
        Err(AppError::ValidationError(
            "Image URL resolves to a private or reserved address".into(),
        ))
    }
}

pub(super) fn is_public_ipv4(address: Ipv4Addr) -> bool {
    let [a, b, c, _] = address.octets();
    // Note: 198.18.0.0/15 is intentionally permitted because transparent proxy
    // tools (Clash / Mihomo / Surge Fake-IP) map public domains into that range.
    !(a == 0
        || a == 10
        || a == 127
        || (a == 100 && (64..=127).contains(&b))
        || (a == 169 && b == 254)
        || (a == 172 && (16..=31).contains(&b))
        || (a == 192 && b == 0 && c == 0)
        || (a == 192 && b == 0 && c == 2)
        || (a == 192 && b == 168)
        || (a == 198 && b == 51 && c == 100)
        || (a == 203 && b == 0 && c == 113)
        || a >= 224)
}

pub(super) fn is_public_ipv6(address: Ipv6Addr) -> bool {
    if let Some(mapped) = address.to_ipv4_mapped() {
        return is_public_ipv4(mapped);
    }
    let segments = address.segments();
    // Reject deprecated IPv4-compatible IPv6 (`::/96`) and NAT64 (`64:ff9b::/96`)
    // ranges whose embedded IPv4 address could target internal networks.
    if segments[..6] == [0; 6] || (segments[0] == 0x0064 && segments[1] == 0xff9b) {
        return false;
    }
    !(address.is_unspecified()
        || address.is_loopback()
        || (segments[0] & 0xfe00) == 0xfc00
        || (segments[0] & 0xffc0) == 0xfe80
        || (segments[0] & 0xffc0) == 0xfec0
        || (segments[0] & 0xff00) == 0xff00
        || (segments[0] == 0x2001 && segments[1] == 0x0db8))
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
            "http://[fe80::1]/poster.jpg",
            "http://[fd00::1]/poster.jpg",
            "http://127.0.0.1/poster.jpg",
            "http://169.254.169.254/latest/meta-data/",
        ] {
            let url = reqwest::Url::parse(raw)?;
            assert!(
                validate_remote_image_url(&url, true).await.is_err(),
                "{raw} must be rejected even when HTTP proxy is configured"
            );
            assert!(
                validate_remote_image_url(&url, false).await.is_err(),
                "{raw} must be rejected without HTTP proxy"
            );
        }
        Ok(())
    }
}
