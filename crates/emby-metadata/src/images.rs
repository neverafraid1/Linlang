//! Image download and local cache management.

use std::collections::HashMap;
use std::io::{self, BufRead, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::SystemTime;

use crate::error::{MetadataError, ProviderResult};
use crate::provider::OutboundPolicy;
use emby_core::concurrency::{KeyedAsyncLocks, lock_unpoisoned, until_cancelled};
use image::GenericImageView;
use reqwest::Client;
use sha2::{Digest, Sha256};
use tokio::sync::{Semaphore, watch};
use tracing::debug;

mod verified;
pub use verified::{authorized_artwork_path, open_artwork};

const MAX_IMAGE_BYTES: usize = 32 * 1024 * 1024;
const MAX_CONCURRENT_IMAGE_DECODES: usize = 4;
// Each seek past a JPEG segment discards the reader's prefetched bytes.
const IMAGE_HEADER_BUFFER_BYTES: usize = 512;
const MAX_JPEG_MARKERS: usize = 1024;
const MAX_JPEG_FILL_BYTES: usize = 64 * 1024;

static IMAGE_DECODE_SEMAPHORE: LazyLock<Arc<Semaphore>> =
    LazyLock::new(|| Arc::new(Semaphore::new(MAX_CONCURRENT_IMAGE_DECODES)));

static ARTWORK_FLIGHTS: LazyLock<ArtworkFlightTable> = LazyLock::new(ArtworkFlightTable::default);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct ArtworkFlightKey {
    url_hash: [u8; 32],
    policy: OutboundPolicy,
}

impl ArtworkFlightKey {
    /// Hash the full URL (including userinfo, path, and all query/auth parameters,
    /// excluding only `#fragment`) together with `policy` so both in-flight
    /// coalescing and negative caching share one exact authorization identity
    /// without storing raw URLs or credentials in memory or logs.
    pub(crate) fn from_url(url: &reqwest::Url, policy: OutboundPolicy) -> Self {
        let mut normalized = url.clone();
        normalized.set_fragment(None);
        let url_hash: [u8; 32] = Sha256::digest(normalized.as_str().as_bytes()).into();
        Self { url_hash, policy }
    }

    pub(crate) fn negative_cache_key(&self) -> Arc<str> {
        let policy_tag = match self.policy {
            OutboundPolicy::PublicOnly => "public",
            OutboundPolicy::AllowLoopbackForTests => "loopback_test",
        };
        format!("artwork:{policy_tag}:{}", hex::encode(self.url_hash)).into()
    }
}

struct DownloadedArtwork {
    tagged: TaggedImage<Arc<[u8]>>,
    content_type: Option<String>,
    dimensions: (u32, u32),
}

type ArtworkFlightSlot = watch::Sender<Option<Arc<DownloadedArtwork>>>;

#[derive(Default)]
struct ArtworkFlightTable(Mutex<HashMap<ArtworkFlightKey, ArtworkFlightSlot>>);

enum ArtworkFlightLookup<'a> {
    Shared(Arc<DownloadedArtwork>),
    Leader(ArtworkFlightGuard<'a>),
}

struct ArtworkFlightGuard<'a> {
    table: &'a ArtworkFlightTable,
    key: ArtworkFlightKey,
    result: Option<Arc<DownloadedArtwork>>,
}

impl ArtworkFlightGuard<'_> {
    fn publish(&mut self, artwork: Arc<DownloadedArtwork>) {
        self.result = Some(artwork);
    }
}

impl Drop for ArtworkFlightGuard<'_> {
    fn drop(&mut self) {
        let sender = lock_unpoisoned(&self.table.0).remove(&self.key);
        if let Some(artwork) = self.result.take()
            && let Some(sender) = sender
        {
            let _ = sender.send(Some(artwork));
        }
    }
}

impl ArtworkFlightTable {
    async fn acquire(&self, key: ArtworkFlightKey) -> ArtworkFlightLookup<'_> {
        loop {
            let mut waiting = {
                let mut flights = lock_unpoisoned(&self.0);
                if let Some(sender) = flights.get(&key) {
                    sender.subscribe()
                } else {
                    let (tx, _rx) = watch::channel(None);
                    flights.insert(key, tx);
                    return ArtworkFlightLookup::Leader(ArtworkFlightGuard {
                        table: self,
                        key,
                        result: None,
                    });
                }
            };
            if waiting.changed().await.is_ok()
                && let Some(artwork) = waiting.borrow_and_update().clone()
            {
                return ArtworkFlightLookup::Shared(artwork);
            }
        }
    }
}

fn artwork_flight_key(url: &reqwest::Url, policy: OutboundPolicy) -> ArtworkFlightKey {
    ArtworkFlightKey::from_url(url, policy)
}

pub const MAX_STORED_IMAGE_BYTES: u64 = 64 * 1024 * 1024;
pub const MAX_RENDER_DIMENSION: u32 = 8192;
// Posters are decoded at their source resolution before they can be resized.
// Keep one deliberately generous lane, but never let a quick media-library
// scroll retain multiple 256 MiB allocator arenas in the server process.
const MAX_IMAGE_DECODE_ALLOC: u64 = 128 * 1024 * 1024;

fn image_limits() -> image::Limits {
    let mut limits = image::Limits::default();
    limits.max_image_width = Some(MAX_RENDER_DIMENSION);
    limits.max_image_height = Some(MAX_RENDER_DIMENSION);
    limits.max_alloc = Some(MAX_IMAGE_DECODE_ALLOC);
    limits
}

pub fn decode_image_with_limits(source: &[u8]) -> Result<image::DynamicImage, image::ImageError> {
    if source.len() as u64 > MAX_STORED_IMAGE_BYTES {
        return Err(image::ImageError::IoError(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "image source exceeds the 64 MiB render limit",
        )));
    }
    let mut reader = image::ImageReader::new(std::io::Cursor::new(source)).with_guessed_format()?;
    reader.limits(image_limits());
    reader.decode()
}

/// Reads image dimensions from format headers without decompressing full pixel
/// buffers, while rejecting unknown formats, zero dimensions, and images
/// exceeding `MAX_STORED_IMAGE_BYTES` or `MAX_RENDER_DIMENSION`.
pub fn read_image_dimensions_with_limits(source: &[u8]) -> Result<(u32, u32), image::ImageError> {
    validate_image_header_source_len(source.len() as u64)?;
    read_image_dimensions(std::io::Cursor::new(source))
}

/// Read a stored image's header on a blocking worker without decoding its pixels.
// runtime-guard: allow-blocking(spawn_blocking-image-header-reader)
pub fn read_image_dimensions_from_file_with_limits(
    path: &Path,
) -> Result<(u32, u32), image::ImageError> {
    // Opening a FIFO can block before we get a descriptor to check.
    validate_image_file(&std::fs::metadata(path)?)?;
    let file = std::fs::File::open(path)?;
    read_open_image_dimensions(file)
}

/// Read the verified descriptor without reopening its logical pathname.
// runtime-guard: allow-blocking(spawn_blocking-image-header-reader)
pub fn read_open_image_dimensions(file: std::fs::File) -> Result<(u32, u32), image::ImageError> {
    validate_image_file(&file.metadata()?)?;
    read_image_dimensions(io::BufReader::with_capacity(
        IMAGE_HEADER_BUFFER_BYTES,
        file,
    ))
}

fn validate_image_file(metadata: &std::fs::Metadata) -> Result<(), image::ImageError> {
    if !metadata.is_file() {
        let error = io::Error::new(io::ErrorKind::NotFound, "image path is not a regular file");
        return Err(error.into());
    }
    validate_image_header_source_len(metadata.len())
}

fn invalid_image_data(message: &'static str) -> image::ImageError {
    io::Error::new(io::ErrorKind::InvalidData, message).into()
}

fn validate_image_header_source_len(len: u64) -> Result<(), image::ImageError> {
    if len == 0 {
        return Err(invalid_image_data("image source is empty"));
    }
    if len > MAX_STORED_IMAGE_BYTES {
        return Err(invalid_image_data(
            "image source exceeds the 64 MiB render limit",
        ));
    }
    Ok(())
}

fn read_image_dimensions(mut reader: impl BufRead + Seek) -> Result<(u32, u32), image::ImageError> {
    // GIF dimensions live in the logical screen descriptor, before any frames.
    let header = reader.fill_buf()?;
    if header.starts_with(b"GIF87a") || header.starts_with(b"GIF89a") {
        if header.len() < 13 {
            return Err(invalid_image_data("truncated GIF header"));
        }
        return validate_image_dimensions(
            u32::from(u16::from_le_bytes([header[6], header[7]])),
            u32::from(u16::from_le_bytes([header[8], header[9]])),
        );
    }
    if let Some(dimensions) = read_jpeg_dimensions_bounded(&mut reader)? {
        return Ok(dimensions);
    }
    let mut reader = image::ImageReader::new(reader).with_guessed_format()?;
    if reader.format().is_none() {
        return Err(image::ImageError::Unsupported(
            image::error::UnsupportedError::from_format_and_kind(
                image::error::ImageFormatHint::Unknown,
                image::error::UnsupportedErrorKind::Format(image::error::ImageFormatHint::Unknown),
            ),
        ));
    }
    reader.limits(image_limits());
    let (width, height) = reader.into_dimensions()?;
    validate_image_dimensions(width, height)
}

fn validate_image_dimensions(width: u32, height: u32) -> Result<(u32, u32), image::ImageError> {
    if width == 0 || height == 0 || width > MAX_RENDER_DIMENSION || height > MAX_RENDER_DIMENSION {
        return Err(invalid_image_data("image dimensions exceed limits"));
    }
    Ok((width, height))
}

fn read_jpeg_bytes<const N: usize>(
    reader: &mut impl io::Read,
) -> Result<[u8; N], image::ImageError> {
    let mut bytes = [0; N];
    match reader.read_exact(&mut bytes) {
        Ok(()) => Ok(bytes),
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
            Err(invalid_image_data("truncated JPEG header"))
        }
        Err(error) => Err(error.into()),
    }
}

// Bound fill bytes separately so a run of 0xff cannot bypass the marker limit.
fn read_jpeg_marker(
    reader: &mut impl io::Read,
    fill_bytes: &mut usize,
) -> Result<u8, image::ImageError> {
    let [prefix] = read_jpeg_bytes::<1>(reader)?;
    if prefix != 0xff {
        return Err(invalid_image_data("invalid JPEG marker prefix"));
    }
    loop {
        let [marker] = read_jpeg_bytes::<1>(reader)?;
        if marker != 0xff {
            return Ok(marker);
        }
        *fill_bytes += 1;
        if *fill_bytes > MAX_JPEG_FILL_BYTES {
            return Err(invalid_image_data("too many JPEG fill bytes"));
        }
    }
}

/// The JPEG decoder buffers the entire source even for dimensions. Stop at
/// the first frame header and seek past metadata without reading its payload.
fn read_jpeg_dimensions_bounded(
    reader: &mut (impl BufRead + Seek),
) -> Result<Option<(u32, u32)>, image::ImageError> {
    let mut signature = [0; 2];
    let is_jpeg = match reader.read_exact(&mut signature) {
        Ok(()) => signature == [0xff, 0xd8],
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => false,
        Err(error) => return Err(error.into()),
    };
    if !is_jpeg {
        reader.rewind()?;
        return Ok(None);
    }

    let mut fill_bytes = 0;
    for _ in 0..MAX_JPEG_MARKERS {
        let marker = read_jpeg_marker(reader, &mut fill_bytes)?;
        match marker {
            0xd9 | 0xda => return Err(invalid_image_data("JPEG SOS or EOI before SOF")),
            0x00 | 0x01 | 0xd0..=0xd8 => continue,
            _ => {}
        }

        let seg_len = u16::from_be_bytes(read_jpeg_bytes(reader)?);
        if seg_len < 2 {
            return Err(invalid_image_data("invalid JPEG segment length"));
        }
        if matches!(
            marker,
            0xc0..=0xc3 | 0xc5..=0xc7 | 0xc9..=0xcb | 0xcd..=0xcf
        ) {
            if seg_len < 7 {
                return Err(invalid_image_data("short JPEG frame header"));
            }
            let [_precision, h1, h2, w1, w2] = read_jpeg_bytes::<5>(reader)?;
            let height = u32::from(u16::from_be_bytes([h1, h2]));
            let width = u32::from(u16::from_be_bytes([w1, w2]));
            return validate_image_dimensions(width, height).map(Some);
        }
        reader.seek(SeekFrom::Current(i64::from(seg_len - 2)))?;
    }
    Err(invalid_image_data("too many JPEG markers before SOF"))
}

#[derive(Debug, Clone)]
pub struct StoredImageBlob {
    pub path: PathBuf,
    pub tag: String,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub size: i64,
    pub format: String,
    pub already_existed: bool,
}

pub const IMAGE_HASH_OFFLOAD_THRESHOLD_BYTES: usize = 64 * 1024;

/// Stable content identity shared by scraper, upload, and Emby import paths.
pub fn image_content_tag(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Borrowed or owned byte buffers accepted by [`store_image_blob`].
/// Owned buffers (`Vec<u8>`, `Box<[u8]>`, `Arc<[u8]>`, `String`) move directly
/// into SHA-256 hashing and atomic blob publication without copying, while
/// borrowed references (`&[u8]`, `&[u8; N]`, `&Vec<u8>`, `&bytes::Bytes`, etc.)
/// allocate once as before.
pub trait IntoImageBytes {
    type Buffer: AsRef<[u8]> + Send + 'static;
    fn into_image_bytes(self) -> Self::Buffer;
}

impl IntoImageBytes for Vec<u8> {
    type Buffer = Vec<u8>;
    fn into_image_bytes(self) -> Vec<u8> {
        self
    }
}

impl IntoImageBytes for Box<[u8]> {
    type Buffer = Box<[u8]>;
    fn into_image_bytes(self) -> Box<[u8]> {
        self
    }
}

impl IntoImageBytes for Arc<[u8]> {
    type Buffer = Arc<[u8]>;
    fn into_image_bytes(self) -> Arc<[u8]> {
        self
    }
}

impl IntoImageBytes for String {
    type Buffer = Vec<u8>;
    fn into_image_bytes(self) -> Vec<u8> {
        self.into_bytes()
    }
}

impl<T: AsRef<[u8]> + ?Sized> IntoImageBytes for &T {
    type Buffer = Vec<u8>;
    fn into_image_bytes(self) -> Vec<u8> {
        self.as_ref().to_vec()
    }
}

/// Store original image bytes once for the whole installation. Database rows
/// remain the source of ownership; the blob path is deliberately independent
/// of an item/person ID so identical artwork can be shared safely.
pub async fn store_image_blob(
    cache_dir: &Path,
    data: impl IntoImageBytes,
    content_type: Option<&str>,
    format_hint: Option<&str>,
) -> ProviderResult<StoredImageBlob> {
    TaggedImage::from_bytes_async(data.into_image_bytes())
        .await?
        .store(cache_dir, content_type, format_hint)
        .await
}

// The blob name includes the content hash and format. Use it across both
// configured and canonical cache paths, including symlinked cache roots.
static BLOB_WRITES: LazyLock<KeyedAsyncLocks<std::ffi::OsString>> =
    LazyLock::new(KeyedAsyncLocks::default);

/// Share the publication lock with immediate cleanup of legacy originals.
pub async fn lock_image_path(path: &Path) -> io::Result<tokio::sync::OwnedMutexGuard<()>> {
    let name = path.file_name().ok_or(io::ErrorKind::InvalidInput)?;
    Ok(BLOB_WRITES.lock_for(name.to_owned()).lock_owned().await)
}

// runtime-guard: allow-blocking(spawn_blocking-blob-publication)
fn publish_blob(path: &Path, bytes: &[u8]) -> io::Result<bool> {
    let directory = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
    std::fs::create_dir_all(directory)?;
    match std::fs::symlink_metadata(path) {
        Ok(meta) if !meta.is_file() => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "image cache target is not a regular file",
            ));
        }
        Ok(meta) if meta.len() == bytes.len() as u64 && std::fs::read(path)? == bytes => {
            // Reuse and pruning check the same file under the same owner.
            let file = std::fs::OpenOptions::new().write(true).open(path)?;
            file.set_modified(SystemTime::now())?;
            return Ok(true);
        }
        Ok(_) => {} // Repair truncated or corrupt content by atomic replacement.
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    let mut temp = tempfile::Builder::new()
        .prefix(".image-")
        .suffix(".tmp")
        .tempfile_in(directory)?;
    temp.write_all(bytes)?;
    temp.flush()?;
    temp.persist(path).map_err(|error| error.error)?;
    Ok(false)
}

/// Called by the blocking orphan sweep after excluding referenced paths.
/// A publisher takes precedence. Recheck age under its lock before unlinking.
// runtime-guard: allow-blocking(spawn_blocking-orphaned-image-pruner)
pub fn prune_unreferenced_image(path: &Path, cutoff: SystemTime) -> io::Result<Option<u64>> {
    let name = path.file_name().ok_or(io::ErrorKind::InvalidInput)?;
    let Ok(_guard) = BLOB_WRITES.lock_for(name.to_owned()).try_lock_owned() else {
        return Ok(None);
    };
    let meta = match std::fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    if !meta.is_file() || meta.modified()? >= cutoff {
        return Ok(None);
    }
    match std::fs::remove_file(path) {
        Ok(()) => Ok(Some(meta.len())),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// Keep the SHA-256 tied to the exact bytes that will be published.
#[derive(Debug, Clone)]
pub struct TaggedImage<B> {
    bytes: B,
    tag: String,
}

impl<B: AsRef<[u8]>> TaggedImage<B> {
    pub fn new(bytes: B) -> Self {
        let tag = image_content_tag(bytes.as_ref());
        Self { bytes, tag }
    }

    pub fn tag(&self) -> &str {
        &self.tag
    }

    pub fn as_bytes(&self) -> &[u8] {
        self.bytes.as_ref()
    }
}

impl<B: AsRef<[u8]> + Send + 'static> TaggedImage<B> {
    /// Compute the SHA-256 content tag once, offloading payloads above
    /// [`IMAGE_HASH_OFFLOAD_THRESHOLD_BYTES`] onto Tokio's blocking pool so
    /// multi-megabyte uploads never stall async worker threads while retaining
    /// the digest bound to the exact bytes for comparison and publication.
    pub async fn from_bytes_async(bytes: B) -> ProviderResult<Self> {
        if bytes.as_ref().len() <= IMAGE_HASH_OFFLOAD_THRESHOLD_BYTES {
            return Ok(Self::new(bytes));
        }
        tokio::task::spawn_blocking(move || Self::new(bytes))
            .await
            .map_err(|error| {
                MetadataError::InternalError(format!("Image hash task failed: {error}"))
            })
    }

    pub async fn store(
        self,
        cache_dir: &Path,
        content_type: Option<&str>,
        format_hint: Option<&str>,
    ) -> ProviderResult<StoredImageBlob> {
        let Self { bytes, tag } = self;
        let slice = bytes.as_ref();
        let format = normalized_image_format(content_type, format_hint, slice).to_string();
        let size = i64::try_from(slice.len())
            .map_err(|_| MetadataError::ValidationError("Image is too large".into()))?;
        let directory = cache_dir.join("images").join("blobs").join(&tag[..2]);
        let name = format!("{tag}.{format}");
        let path = directory.join(&name);
        let guard = lock_image_path(&path).await?;
        let target = path.clone();
        // A cancelled caller only drops the join handle. The worker owns
        // both the path guard and the temporary file through publication.
        let already_existed = tokio::task::spawn_blocking(move || {
            let _guard = guard;
            publish_blob(&target, bytes.as_ref())
        })
        .await
        .map_err(io::Error::other)??;
        Ok(StoredImageBlob {
            path,
            tag,
            width: None,
            height: None,
            size,
            format,
            already_existed,
        })
    }
}

fn artwork_cancelled() -> MetadataError {
    MetadataError::Cancelled("Artwork 请求已取消".into())
}

async fn fetch_and_validate_artwork(
    client: &Client,
    url: &reqwest::Url,
    policy: OutboundPolicy,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> ProviderResult<Arc<DownloadedArtwork>> {
    let flight_key = artwork_flight_key(url, policy);
    let mut flight = match until_cancelled(cancel_rx, ARTWORK_FLIGHTS.acquire(flight_key))
        .await
        .ok_or_else(artwork_cancelled)?
    {
        ArtworkFlightLookup::Shared(artwork) => return Ok(artwork),
        ArtworkFlightLookup::Leader(guard) => guard,
    };
    let resp =
        crate::provider::get_artwork_response_with_policy(client, url.as_str(), policy, cancel_rx)
            .await?;
    if !resp.status().is_success() {
        return Err(crate::provider::classify_upstream_http_status(
            "Artwork",
            resp.status(),
        ));
    }
    let content_type = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let bytes =
        crate::provider::read_bounded_bytes("Artwork", resp, MAX_IMAGE_BYTES, cancel_rx, |limit| {
            MetadataError::ValidationError(format!(
                "Remote image exceeds the {} MiB limit",
                limit / 1024 / 1024
            ))
        })
        .await?;
    let (bytes, dimensions) = validate_remote_image_cancelable(bytes, cancel_rx).await?;
    let tagged = TaggedImage::from_bytes_async(Arc::<[u8]>::from(bytes)).await?;
    let artwork = Arc::new(DownloadedArtwork {
        tagged,
        content_type,
        dimensions,
    });
    flight.publish(Arc::clone(&artwork));
    Ok(artwork)
}

/// Download a remote image from a validated public HTTP(S) URL and place its
/// content-addressed blob in the cache.
pub async fn download_image(
    client: &Client,
    url: &str,
    cache_dir: &Path,
) -> ProviderResult<StoredImageBlob> {
    download_image_with_policy(client, url, cache_dir, OutboundPolicy::PublicOnly).await
}

/// Variant of [`download_image`] accepting an explicit [`OutboundPolicy`].
/// Production callers must use [`download_image`] (`OutboundPolicy::PublicOnly`);
/// [`OutboundPolicy::AllowLoopbackForTests`] exists solely for local mock HTTP
/// servers in tests.
pub async fn download_image_with_policy(
    client: &Client,
    url: &str,
    cache_dir: &Path,
    policy: OutboundPolicy,
) -> ProviderResult<StoredImageBlob> {
    download_image_with_policy_cancelable(client, url, cache_dir, policy, None).await
}

/// Cancelable variant of [`download_image_with_policy`]. Cancellation is
/// honoured while waiting on `ARTWORK_FLIGHTS`, during HTTP send/redirects,
/// while streaming the response body, and while waiting on the decode
/// semaphore. Once [`store_image_blob`] is entered, file publication always
/// runs to completion so temporary files and path locks remain owned cleanly.
pub async fn download_image_with_policy_cancelable(
    client: &Client,
    url: &str,
    cache_dir: &Path,
    policy: OutboundPolicy,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> ProviderResult<StoredImageBlob> {
    if cancel_rx.is_some_and(|rx| *rx.borrow()) {
        return Err(artwork_cancelled());
    }
    let validated =
        emby_core::outbound::validate_outbound_http_url(url, policy).map_err(|reason| {
            MetadataError::ValidationError(format!("Invalid artwork URL: {reason}"))
        })?;
    let parsed = reqwest::Url::parse(validated.as_str())
        .map_err(|_| MetadataError::ValidationError("Invalid artwork URL".into()))?;
    let downloaded = fetch_and_validate_artwork(client, &parsed, policy, cancel_rx).await?;
    if cancel_rx.is_some_and(|rx| *rx.borrow()) {
        return Err(artwork_cancelled());
    }
    let format_hint = image_extension(parsed.as_str());
    let mut stored = downloaded
        .tagged
        .clone()
        .store(
            cache_dir,
            downloaded.content_type.as_deref(),
            Some(format_hint),
        )
        .await?;
    stored.width = Some(downloaded.dimensions.0);
    stored.height = Some(downloaded.dimensions.1);
    debug!(path = %stored.path.display(), reused = stored.already_existed, "Stored image blob");
    Ok(stored)
}

#[cfg(test)]
async fn run_bounded_image_decode<F>(
    bytes: Vec<u8>,
    semaphore: Arc<Semaphore>,
    decode: F,
) -> ProviderResult<(Vec<u8>, (u32, u32))>
where
    F: FnOnce(&[u8]) -> ProviderResult<(u32, u32)> + Send + 'static,
{
    run_bounded_image_decode_cancelable(bytes, semaphore, None, decode).await
}

async fn run_bounded_image_decode_cancelable<F>(
    bytes: Vec<u8>,
    semaphore: Arc<Semaphore>,
    cancel_rx: Option<&watch::Receiver<bool>>,
    decode: F,
) -> ProviderResult<(Vec<u8>, (u32, u32))>
where
    F: FnOnce(&[u8]) -> ProviderResult<(u32, u32)> + Send + 'static,
{
    let permit = until_cancelled(cancel_rx, semaphore.acquire_owned())
        .await
        .ok_or_else(artwork_cancelled)?
        .map_err(|_| MetadataError::InternalError("Image decode limiter closed".into()))?;
    if cancel_rx.is_some_and(|rx| *rx.borrow()) {
        return Err(artwork_cancelled());
    }
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let dimensions = decode(&bytes)?;
        Ok::<_, MetadataError>((bytes, dimensions))
    })
    .await
    .map_err(|error| MetadataError::InternalError(format!("Image validation failed: {error}")))?
}

async fn validate_remote_image_cancelable(
    bytes: Vec<u8>,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> ProviderResult<(Vec<u8>, (u32, u32))> {
    run_bounded_image_decode_cancelable(
        bytes,
        Arc::clone(&IMAGE_DECODE_SEMAPHORE),
        cancel_rx,
        |raw| {
            decode_image_with_limits(raw)
                .map(|image| image.dimensions())
                .map_err(|_| {
                    MetadataError::ValidationError("Invalid or corrupt remote image".into())
                })
        },
    )
    .await
}

/// Decode downloaded artwork on the blocking pool before publishing its blob.
/// A valid signature and dimensions do not guarantee a usable pixel stream.
/// Acquires an owned permit from [`IMAGE_DECODE_SEMAPHORE`] before scheduling
/// blocking work and holds it inside the blocking closure until decode finishes.
pub async fn validate_remote_image(bytes: Vec<u8>) -> ProviderResult<(Vec<u8>, (u32, u32))> {
    validate_remote_image_cancelable(bytes, None).await
}

fn image_extension(url: &str) -> &'static str {
    let extension = reqwest::Url::parse(url).ok().and_then(|url| {
        Path::new(url.path())
            .extension()
            .and_then(|extension| extension.to_str())
            .map(str::to_ascii_lowercase)
    });
    match extension.as_deref() {
        Some("jpeg") => "jpeg",
        Some("png") => "png",
        Some("webp") => "webp",
        Some("gif") => "gif",
        Some("bmp") => "bmp",
        Some("tif") => "tif",
        Some("tiff") => "tiff",
        _ => "jpg",
    }
}

/// Detect common raster image magic signatures (`PNG`, `JPEG`, `WEBP`, `GIF`,
/// `BMP`) and return `(canonical_extension, mime_type)`.
pub fn detect_raster_image_signature(bytes: &[u8]) -> Option<(&'static str, &'static str)> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some(("png", "image/png"))
    } else if bytes.starts_with(b"\xff\xd8\xff") {
        Some(("jpg", "image/jpeg"))
    } else if bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP") {
        Some(("webp", "image/webp"))
    } else if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        Some(("gif", "image/gif"))
    } else if bytes.starts_with(b"BM") {
        Some(("bmp", "image/bmp"))
    } else {
        None
    }
}

/// Returns `true` when `bytes` starts with a recognized raster image signature.
pub fn has_raster_image_signature(bytes: &[u8]) -> bool {
    detect_raster_image_signature(bytes).is_some()
}

fn normalized_image_format(
    content_type: Option<&str>,
    format_hint: Option<&str>,
    bytes: &[u8],
) -> &'static str {
    // Prefer file signatures so inconsistent upstream Content-Type headers do
    // not create two physical paths for identical bytes.
    if let Some((ext, _)) = detect_raster_image_signature(bytes) {
        return ext;
    }
    let content_type = content_type.unwrap_or_default().to_ascii_lowercase();
    if content_type.contains("png") {
        return "png";
    }
    if content_type.contains("webp") {
        return "webp";
    }
    if content_type.contains("gif") {
        return "gif";
    }
    if content_type.contains("bmp") {
        return "bmp";
    }
    if content_type.contains("tiff") {
        return "tiff";
    }
    if content_type.contains("jpeg") || content_type.contains("jpg") {
        return "jpg";
    }
    match format_hint
        .unwrap_or_default()
        .to_ascii_lowercase()
        .as_str()
    {
        "png" => "png",
        "webp" => "webp",
        "gif" => "gif",
        "bmp" => "bmp",
        "tif" | "tiff" => "tiff",
        _ => "jpg",
    }
}

#[cfg(test)]
mod tests {
    use super::{
        BLOB_WRITES, MAX_RENDER_DIMENSION, MAX_STORED_IMAGE_BYTES, SystemTime, image_content_tag,
        image_extension, prune_unreferenced_image, read_image_dimensions_from_file_with_limits,
        read_image_dimensions_with_limits, store_image_blob,
    };

    #[test]
    fn rejects_non_images_and_truncated_payloads() {
        for bytes in [
            b"".as_slice(),
            b"<html>error</html>",
            b"\x89PNG\r\n\x1a\nbroken",
            b"\xff\xd8\xff",
        ] {
            assert!(super::decode_image_with_limits(bytes).is_err());
        }
    }

    #[test]
    fn image_extension_uses_only_a_safe_url_path_extension() {
        assert_eq!(
            image_extension("https://example.test/poster.PNG?token=a.b"),
            "png"
        );
        assert_eq!(image_extension("https://example.test/image"), "jpg");
        assert_eq!(
            image_extension("https://example.test/image.exe?name=poster.jpg"),
            "jpg"
        );
    }

    #[test]
    fn raster_signature_detection_covers_supported_magic_headers() {
        use super::{detect_raster_image_signature, has_raster_image_signature};

        assert_eq!(
            detect_raster_image_signature(b"\xff\xd8\xff\xe0"),
            Some(("jpg", "image/jpeg"))
        );
        assert_eq!(
            detect_raster_image_signature(b"\x89PNG\r\n\x1a\npayload"),
            Some(("png", "image/png"))
        );
        assert_eq!(
            detect_raster_image_signature(b"RIFF\x00\x00\x00\x00WEBP"),
            Some(("webp", "image/webp"))
        );
        assert_eq!(
            detect_raster_image_signature(b"GIF87a"),
            Some(("gif", "image/gif"))
        );
        assert_eq!(
            detect_raster_image_signature(b"GIF89a"),
            Some(("gif", "image/gif"))
        );
        assert_eq!(
            detect_raster_image_signature(b"BM\x36\x00"),
            Some(("bmp", "image/bmp"))
        );
        assert!(has_raster_image_signature(b"\xff\xd8\xff"));
        assert!(!has_raster_image_signature(b"<html>not an image</html>"));
        assert!(!has_raster_image_signature(b"RIFF\x00\x00\x00\x00WAVE"));
    }

    #[tokio::test]
    async fn identical_content_reuses_one_blob_and_signature_controls_extension()
    -> anyhow::Result<()> {
        let cache_dir =
            std::env::temp_dir().join(format!("linlang-image-blob-{}", uuid::Uuid::new_v4()));
        let png = b"\x89PNG\r\n\x1a\nnot-a-decoded-image";
        let first = store_image_blob(&cache_dir, png, Some("image/jpeg"), Some("jpg")).await?;
        let second = store_image_blob(&cache_dir, png, Some("image/png"), Some("png")).await?;

        assert_eq!(first.tag, image_content_tag(png));
        assert_eq!(first.path, second.path);
        assert_eq!((first.width, first.height), (None, None));
        assert!(!first.already_existed);
        assert!(second.already_existed);
        assert_eq!(first.format, "png");
        tokio::fs::remove_dir_all(cache_dir).await?;
        Ok(())
    }

    #[tokio::test]
    async fn publishing_repairs_truncation_and_excludes_pruning_for_this_blob_only()
    -> anyhow::Result<()> {
        let cache = tempfile::tempdir()?;
        let bytes = b"test original image";
        let store = || store_image_blob(cache.path(), bytes, None, Some("jpg"));
        let (first, second) = tokio::join!(store(), store());
        let first = first?;
        assert_ne!(first.already_existed, second?.already_existed);
        let path = first.path;
        let other = store_image_blob(cache.path(), b"other", None, Some("jpg")).await?;
        let guard = BLOB_WRITES
            .lock_for(
                path.file_name()
                    .ok_or_else(|| anyhow::anyhow!("missing blob path component"))?
                    .to_owned(),
            )
            .lock_owned()
            .await;
        let cutoff = SystemTime::now() + std::time::Duration::from_secs(60);
        assert_eq!(prune_unreferenced_image(&path, cutoff)?, None);
        assert_eq!(prune_unreferenced_image(&other.path, cutoff)?, Some(5));
        drop(guard);
        tokio::fs::write(&path, vec![0; bytes.len()]).await?;
        assert!(!store().await?.already_existed);
        assert_eq!(tokio::fs::read(&path).await?, bytes);
        tokio::fs::write(&path, b"partial").await?;
        let repaired = store().await?;
        assert!(!repaired.already_existed);
        assert_eq!(tokio::fs::read(&path).await?, bytes);
        assert_eq!(
            prune_unreferenced_image(&path, SystemTime::UNIX_EPOCH)?,
            None
        );
        assert_eq!(
            prune_unreferenced_image(&path, cutoff)?,
            Some(bytes.len() as u64)
        );
        assert_eq!(
            tokio::fs::read_dir(
                path.parent()
                    .ok_or_else(|| anyhow::anyhow!("missing blob path component"))?
            )
            .await?
            .next_entry()
            .await?
            .map(|e| e.path()),
            None
        );
        Ok(())
    }

    #[tokio::test]
    async fn reusing_old_blob_refreshes_mtime_for_orphan_grace_window() -> anyhow::Result<()> {
        let cache_dir =
            std::env::temp_dir().join(format!("linlang-image-mtime-{}", uuid::Uuid::new_v4()));
        let png = b"\x89PNG\r\n\x1a\nreused-blob-mtime-test";
        let first = store_image_blob(&cache_dir, png, Some("image/png"), Some("png")).await?;
        let stale_time = std::time::SystemTime::now() - std::time::Duration::from_secs(48 * 3600);
        std::fs::OpenOptions::new()
            .write(true)
            .open(&first.path)?
            .set_modified(stale_time)?;

        let reused = store_image_blob(&cache_dir, png, Some("image/png"), Some("png")).await?;
        assert!(reused.already_existed);
        let refreshed_mtime = std::fs::metadata(&reused.path)?.modified()?;
        assert!(
            refreshed_mtime > stale_time + std::time::Duration::from_secs(3600),
            "reusing a stale blob must refresh mtime so the daily orphan pruner grace window protects it"
        );
        tokio::fs::remove_dir_all(cache_dir).await?;
        Ok(())
    }

    #[test]
    fn gif_header_requires_complete_descriptor_and_bounded_size() {
        assert_eq!(
            read_image_dimensions_with_limits(b"GIF89a\x02\x00\x03\x00\x80\x00\x00").ok(),
            Some((2, 3))
        );
        assert!(read_image_dimensions_with_limits(b"GIF89a\x02").is_err());
        assert!(read_image_dimensions_with_limits(b"GIF87a\xff\xff\x03\x00\x80\x00\x00").is_err());
    }

    #[test]
    fn read_image_dimensions_with_limits_parses_valid_headers_and_rejects_invalid()
    -> anyhow::Result<()> {
        let mut png_bytes = Vec::new();
        let img = image::RgbaImage::new(17, 29);
        img.write_to(
            &mut std::io::Cursor::new(&mut png_bytes),
            image::ImageFormat::Png,
        )?;
        assert_eq!(read_image_dimensions_with_limits(&png_bytes)?, (17, 29));

        assert!(read_image_dimensions_with_limits(&[]).is_err());
        assert!(read_image_dimensions_with_limits(b"not an image").is_err());

        // Patch PNG IHDR width/height (bytes 16..24) to exceed MAX_RENDER_DIMENSION.
        let mut oversized = png_bytes.clone();
        oversized[16..20].copy_from_slice(&(MAX_RENDER_DIMENSION + 1).to_be_bytes());
        assert!(read_image_dimensions_with_limits(&oversized).is_err());
        Ok(())
    }

    #[test]
    fn jpeg_dimensions_skip_large_exif_and_stop_at_the_frame_header() -> anyhow::Result<()> {
        use std::io::{self, BufReader, Cursor, Read, Seek, SeekFrom};

        struct CountedReader {
            source: Cursor<Vec<u8>>,
            bytes_read: usize,
        }

        impl Read for CountedReader {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                let count = self.source.read(buf)?;
                self.bytes_read += count;
                Ok(count)
            }
        }

        impl Seek for CountedReader {
            fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
                self.source.seek(pos)
            }
        }

        let mut encoded = Cursor::new(Vec::new());
        image::RgbImage::new(321, 479).write_to(&mut encoded, image::ImageFormat::Jpeg)?;
        // Insert a maximum-length APP1 segment immediately after SOI.
        let mut jpeg = b"\xff\xd8\xff\xe1\xff\xffExif\0\0".to_vec();
        jpeg.resize(4 + usize::from(u16::MAX), 0);
        jpeg.extend_from_slice(&encoded.get_ref()[2..]);
        let source = CountedReader {
            source: Cursor::new(jpeg),
            bytes_read: 0,
        };
        let mut reader = BufReader::with_capacity(super::IMAGE_HEADER_BUFFER_BYTES, source);
        assert_eq!(super::read_image_dimensions(&mut reader)?, (321, 479));
        assert!(reader.get_ref().bytes_read <= 4096);

        let end = reader.stream_position()? as usize;
        let jpeg = reader.get_ref().source.get_ref();
        assert_eq!(&jpeg[end - 4..end - 2], &479_u16.to_be_bytes());
        assert_eq!(&jpeg[end - 2..end], &321_u16.to_be_bytes());
        assert!(read_image_dimensions_with_limits(&jpeg[..end - 1]).is_err());
        Ok(())
    }

    #[test]
    fn jpeg_dimensions_reject_invalid_segments_and_dimensions() {
        use std::io::ErrorKind;

        for header in [
            b"\xff\xd8\xff".as_slice(),
            b"\xff\xd8\xff\xe1\xff\xffExif",
            b"\xff\xd8\xff\xdb\x00\x01",
            b"\xff\xd8\xff\xda",
            b"\xff\xd8\xff\xd9",
            b"\xff\xd8\xff\xc0\x00\x06\x08\x00\x01\x00\x01",
            b"\xff\xd8\xff\xc0\x00\x0b\x08\x00\x00\x00\x01",
            b"\xff\xd8\xff\xc0\x00\x0b\x08\x00\x01\x20\x01",
        ] {
            assert!(matches!(
                read_image_dimensions_with_limits(header),
                Err(image::ImageError::IoError(error)) if error.kind() == ErrorKind::InvalidData
            ));
        }
    }

    #[test]
    fn jpeg_dimensions_bound_markers_and_fill_bytes_separately() -> anyhow::Result<()> {
        let frame = b"\xff\xff\xc2\x00\x0b\x08\x00\x1d\x00\x11";
        let mut jpeg = b"\xff\xd8".to_vec();
        jpeg.extend([0xff, 0x01].repeat(super::MAX_JPEG_MARKERS - 1));
        jpeg.extend_from_slice(frame);
        assert_eq!(read_image_dimensions_with_limits(&jpeg)?, (17, 29));

        jpeg.splice(2..2, [0xff, 0xd0]);
        assert!(read_image_dimensions_with_limits(&jpeg).is_err());
        let mut fill = b"\xff\xd8".to_vec();
        fill.resize(2 + super::MAX_JPEG_FILL_BYTES, 0xff);
        fill.extend_from_slice(frame);
        assert!(read_image_dimensions_with_limits(&fill).is_err());
        Ok(())
    }

    #[test]
    fn truncated_webp_header_is_rejected() {
        assert!(read_image_dimensions_with_limits(b"RIFF\x20\x00\x00\x00WEBPVP8 ").is_err());
    }

    #[cfg(unix)]
    #[test]
    fn file_header_reader_rejects_special_files_before_open() -> anyhow::Result<()> {
        // Opening a socket would return an OS error, so this catches a missing
        // preflight check without risking a blocked test on a FIFO.
        let path = std::env::temp_dir().join(format!("{}.sock", uuid::Uuid::new_v4()));
        let socket = std::os::unix::net::UnixListener::bind(&path)?;
        let result = read_image_dimensions_from_file_with_limits(&path);
        drop(socket);
        std::fs::remove_file(&path)?;
        assert!(matches!(
            result,
            Err(image::ImageError::IoError(error)) if error.kind() == std::io::ErrorKind::NotFound
        ));
        Ok(())
    }

    #[test]
    fn read_image_dimensions_from_file_with_limits_handles_valid_missing_directory_and_oversized()
    -> anyhow::Result<()> {
        use image::ImageError;
        use std::io::ErrorKind;

        let dir =
            std::env::temp_dir().join(format!("linlang-image-header-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir)?;
        let path = dir.join("poster.png");
        for missing in [&path, &dir] {
            assert!(matches!(
                read_image_dimensions_from_file_with_limits(missing),
                Err(ImageError::IoError(error)) if error.kind() == ErrorKind::NotFound
            ));
        }

        image::RgbaImage::new(19, 27).save(&path)?;
        assert_eq!(
            read_image_dimensions_from_file_with_limits(&path)?,
            (19, 27)
        );

        let mut png = std::fs::read(&path)?;
        png[16..20].copy_from_slice(&(MAX_RENDER_DIMENSION + 1).to_be_bytes());
        std::fs::write(&path, png)?;
        assert!(read_image_dimensions_from_file_with_limits(&path).is_err());
        // Also exercise the dimension limit with a valid IHDR checksum.
        image::RgbaImage::new(1, MAX_RENDER_DIMENSION + 1).save(&path)?;
        assert!(read_image_dimensions_from_file_with_limits(&path).is_err());

        std::fs::write(&path, b"not an image")?;
        assert!(matches!(
            read_image_dimensions_from_file_with_limits(&path),
            Err(ImageError::Unsupported(_))
        ));
        for len in [0, MAX_STORED_IMAGE_BYTES + 1] {
            std::fs::File::create(&path)?.set_len(len)?;
            assert!(matches!(
                read_image_dimensions_from_file_with_limits(&path),
                Err(ImageError::IoError(error)) if error.kind() == ErrorKind::InvalidData
            ));
        }
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    fn valid_test_png() -> image::ImageResult<Vec<u8>> {
        let mut png = Vec::new();
        image::RgbaImage::new(3, 5)
            .write_to(&mut std::io::Cursor::new(&mut png), image::ImageFormat::Png)?;
        Ok(png)
    }

    async fn read_test_http_head(stream: &mut tokio::net::TcpStream) -> std::io::Result<String> {
        use tokio::io::{AsyncBufReadExt, BufReader};

        let mut reader = BufReader::new(stream);
        let mut req = String::new();
        while !req.ends_with("\r\n\r\n") {
            assert_ne!(reader.read_line(&mut req).await?, 0);
        }
        Ok(req)
    }

    async fn write_png_response(
        stream: &mut tokio::net::TcpStream,
        png: &[u8],
    ) -> std::io::Result<()> {
        use tokio::io::AsyncWriteExt;

        let head = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: image/png\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            png.len()
        );
        stream.write_all(head.as_bytes()).await?;
        stream.write_all(png).await
    }

    #[tokio::test]
    async fn download_image_classifies_http_statuses_negative_caches_404_410_and_redacts_secrets()
    -> anyhow::Result<()> {
        use crate::error::MetadataError;
        use crate::provider::{OutboundPolicy, shared_http_client_with_policy};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::AsyncWriteExt;
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let hits = std::sync::Arc::new(AtomicUsize::new(0));
        let server_hits = std::sync::Arc::clone(&hits);

        let statuses = [
            "401 Unauthorized",
            "403 Forbidden",
            "404 Not Found",
            "410 Gone",
            "429 Too Many Requests",
            "502 Bad Gateway",
        ];

        let server = tokio::spawn(async move {
            for status_line in statuses {
                let (mut stream, _) = listener.accept().await?;
                server_hits.fetch_add(1, Ordering::SeqCst);
                let _ = read_test_http_head(&mut stream).await?;
                let reply = format!(
                    "HTTP/1.1 {status_line}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                stream.write_all(reply.as_bytes()).await?;
            }
            Ok::<_, std::io::Error>(())
        });

        let client = shared_http_client_with_policy(
            None,
            std::time::Duration::from_secs(5),
            OutboundPolicy::AllowLoopbackForTests,
        )?;
        let cache = tempfile::tempdir()?;
        let fetch = |path: &str| {
            let client = client.clone();
            let cache_path = cache.path().to_path_buf();
            let url = format!("http://{addr}/{path}?api_key=SUPER_SECRET_IMG_TOKEN");
            async move {
                super::download_image_with_policy(
                    &client,
                    &url,
                    &cache_path,
                    OutboundPolicy::AllowLoopbackForTests,
                )
                .await
            }
        };

        type ErrorCase<'a> = (&'a str, fn(&MetadataError) -> bool, bool);
        let cases: &[ErrorCase<'_>] = &[
            (
                "401",
                |e| matches!(e, MetadataError::ValidationError(_)),
                false,
            ),
            (
                "403",
                |e| matches!(e, MetadataError::ValidationError(_)),
                false,
            ),
            ("404", |e| matches!(e, MetadataError::NotFound(_)), false),
            ("410", |e| matches!(e, MetadataError::NotFound(_)), false),
            ("429", |e| matches!(e, MetadataError::RateLimited(_)), true),
            (
                "502",
                |e| matches!(e, MetadataError::TransientGateway(_)),
                true,
            ),
        ];
        for &(path, check_kind, expected_retryable) in cases {
            let err = fetch(path).await.unwrap_err();
            assert!(check_kind(&err), "unexpected error for {path}: {err:?}");
            assert_eq!(err.is_retryable(), expected_retryable, "{path}");
            assert!(!err.to_string().contains("SUPER_SECRET_IMG_TOKEN"));
        }

        server.await??;
        assert_eq!(hits.load(Ordering::SeqCst), 6);

        // Server is now closed; both 404 and 410 must hit the negative cache as NotFound.
        for path in ["404", "410"] {
            assert!(matches!(fetch(path).await, Err(MetadataError::NotFound(_))));
        }
        Ok(())
    }

    #[tokio::test]
    async fn download_image_classifies_mid_body_reset_as_retryable_and_redacts_url()
    -> anyhow::Result<()> {
        use crate::error::MetadataError;
        use crate::provider::{OutboundPolicy, shared_http_client_with_policy};
        use tokio::io::AsyncWriteExt;
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await?;
            let _ = read_test_http_head(&mut stream).await?;
            // Promise 4096 bytes, write only 8 bytes, then drop the socket.
            let _ = stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: image/png\r\nContent-Length: 4096\r\nConnection: close\r\n\r\n\x89PNG\r\n\x1a\n",
                )
                .await;
            drop(stream);
            Ok::<_, std::io::Error>(())
        });

        let client = shared_http_client_with_policy(
            None,
            std::time::Duration::from_secs(5),
            OutboundPolicy::AllowLoopbackForTests,
        )?;
        let cache = tempfile::tempdir()?;
        let err = super::download_image_with_policy(
            &client,
            &format!("http://{addr}/truncated.png?token=PRIVATE_BODY_SECRET"),
            cache.path(),
            OutboundPolicy::AllowLoopbackForTests,
        )
        .await
        .unwrap_err();
        server.await??;

        assert!(
            matches!(err, MetadataError::TransientGateway(_)),
            "expected retryable TransientGateway on truncated body, got {err:?}"
        );
        assert!(err.is_retryable());
        assert!(!err.to_string().contains("PRIVATE_BODY_SECRET"));
        Ok(())
    }

    #[tokio::test]
    async fn download_image_enforces_public_policy_and_coalesces_identical_urls()
    -> anyhow::Result<()> {
        use crate::error::MetadataError;
        use crate::provider::{OutboundPolicy, shared_http_client_with_policy};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::net::TcpListener;
        use tokio::sync::oneshot;

        let cache = tempfile::tempdir()?;
        let client = shared_http_client_with_policy(
            None,
            std::time::Duration::from_secs(5),
            OutboundPolicy::AllowLoopbackForTests,
        )?;

        // Default `download_image` (PublicOnly) must reject loopback before touching the network.
        let blocked =
            super::download_image(&client, "http://127.0.0.1:9/poster.png", cache.path()).await;
        assert!(matches!(blocked, Err(MetadataError::ValidationError(_))));

        let png = valid_test_png()?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (seen_tx, seen_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let hits = std::sync::Arc::new(AtomicUsize::new(0));
        let server_hits = std::sync::Arc::clone(&hits);

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await?;
            server_hits.fetch_add(1, Ordering::SeqCst);
            let _ = read_test_http_head(&mut stream).await?;
            let _ = seen_tx.send(());
            let _ = release_rx.await;
            write_png_response(&mut stream, &png).await?;
            Ok::<_, std::io::Error>(())
        });

        let shared_url = format!("http://{addr}/shared.png?token=same-token");
        let leader = tokio::spawn({
            let client = client.clone();
            let shared_url = shared_url.clone();
            let dir = cache.path().to_path_buf();
            async move {
                super::download_image_with_policy(
                    &client,
                    &shared_url,
                    &dir,
                    OutboundPolicy::AllowLoopbackForTests,
                )
                .await
            }
        });
        seen_rx.await?;
        let follower = super::download_image_with_policy(
            &client,
            &shared_url,
            cache.path(),
            OutboundPolicy::AllowLoopbackForTests,
        );
        tokio::pin!(follower);
        assert!(futures_util::poll!(&mut follower).is_pending());
        let _ = release_tx.send(());
        let first = leader.await??;
        let second = follower.await?;
        server.await??;
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        assert_eq!(first.tag, second.tag);
        assert_eq!((first.width, first.height), (Some(3), Some(5)));
        Ok(())
    }

    #[tokio::test]
    async fn download_image_never_coalesces_distinct_auth_query_urls() -> anyhow::Result<()> {
        use crate::error::MetadataError;
        use crate::provider::{OutboundPolicy, shared_http_client_with_policy};
        use tokio::io::AsyncWriteExt;
        use tokio::net::TcpListener;
        use tokio::sync::oneshot;

        let cache = tempfile::tempdir()?;
        let client = shared_http_client_with_policy(
            None,
            std::time::Duration::from_secs(5),
            OutboundPolicy::AllowLoopbackForTests,
        )?;
        let png = valid_test_png()?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (valid_seen_tx, valid_seen_rx) = oneshot::channel();
        let (valid_release_tx, valid_release_rx) = oneshot::channel();

        let server = tokio::spawn(async move {
            let (mut s1, _) = listener.accept().await?;
            let req1 = read_test_http_head(&mut s1).await?;
            assert!(req1.contains("token=valid"));
            let _ = valid_seen_tx.send(());

            // Accept the unauthorized caller while the authorized flight is still in progress.
            let (mut s2, _) = listener.accept().await?;
            let req2 = read_test_http_head(&mut s2).await?;
            assert!(req2.contains("token=invalid"));
            s2.write_all(
                b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await?;

            let _ = valid_release_rx.await;
            write_png_response(&mut s1, &png).await?;
            Ok::<_, std::io::Error>(())
        });

        let authed = tokio::spawn({
            let client = client.clone();
            let dir = cache.path().to_path_buf();
            async move {
                super::download_image_with_policy(
                    &client,
                    &format!("http://{addr}/private.png?token=valid"),
                    &dir,
                    OutboundPolicy::AllowLoopbackForTests,
                )
                .await
            }
        });
        valid_seen_rx.await?;
        let unauthed = super::download_image_with_policy(
            &client,
            &format!("http://{addr}/private.png?token=invalid"),
            cache.path(),
            OutboundPolicy::AllowLoopbackForTests,
        )
        .await;
        assert!(matches!(unauthed, Err(MetadataError::ValidationError(_))));
        let _ = valid_release_tx.send(());
        let authed_blob = authed.await??;
        assert_eq!((authed_blob.width, authed_blob.height), (Some(3), Some(5)));
        server.await??;
        Ok(())
    }

    #[tokio::test]
    async fn decode_semaphore_limits_concurrency_and_holds_permit_inside_blocking_decode()
    -> anyhow::Result<()> {
        use std::sync::Arc;
        use tokio::sync::{Semaphore, oneshot};

        let sem = Arc::new(Semaphore::new(1));
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let png = valid_test_png()?;

        let first = tokio::spawn(super::run_bounded_image_decode(
            png.clone(),
            Arc::clone(&sem),
            move |raw| {
                let _ = entered_tx.send(());
                let _ = release_rx.recv();
                let img = super::decode_image_with_limits(raw)
                    .map_err(|_| crate::error::MetadataError::ValidationError("invalid".into()))?;
                Ok(image::GenericImageView::dimensions(&img))
            },
        ));
        entered_rx.await?;
        assert_eq!(sem.available_permits(), 0);

        let second = super::run_bounded_image_decode(png, Arc::clone(&sem), |raw| {
            let img = super::decode_image_with_limits(raw)
                .map_err(|_| crate::error::MetadataError::ValidationError("invalid".into()))?;
            Ok(image::GenericImageView::dimensions(&img))
        });
        tokio::pin!(second);
        assert!(futures_util::poll!(&mut second).is_pending());

        // Even if the first caller aborts its join handle, the permit remains
        // held inside the blocking worker until decode actually finishes.
        first.abort();
        assert_eq!(sem.available_permits(), 0);
        assert!(futures_util::poll!(&mut second).is_pending());

        release_tx.send(())?;
        let (_, dims) = tokio::time::timeout(std::time::Duration::from_secs(5), second).await??;
        assert_eq!(dims, (3, 5));
        assert_eq!(sem.available_permits(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn download_image_cancelable_aborts_before_send_and_during_headers() -> anyhow::Result<()>
    {
        use crate::error::MetadataError;
        use crate::provider::{OutboundPolicy, shared_http_client_with_policy};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;
        use tokio::net::TcpListener;
        use tokio::sync::{oneshot, watch};

        let cache = tempfile::tempdir()?;
        let client = shared_http_client_with_policy(
            None,
            Duration::from_secs(5),
            OutboundPolicy::AllowLoopbackForTests,
        )?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let hits = std::sync::Arc::new(AtomicUsize::new(0));
        let server_hits = std::sync::Arc::clone(&hits);
        let (seen_tx, seen_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await?;
            server_hits.fetch_add(1, Ordering::SeqCst);
            let _ = read_test_http_head(&mut stream).await?;
            let _ = seen_tx.send(());
            let _ = release_rx.await;
            drop(stream);
            Ok::<_, std::io::Error>(())
        });

        let (_pre_tx, pre_rx) = watch::channel(true);
        let pre_err = super::download_image_with_policy_cancelable(
            &client,
            &format!("http://{addr}/pre-cancel.png"),
            cache.path(),
            OutboundPolicy::AllowLoopbackForTests,
            Some(&pre_rx),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(pre_err, MetadataError::Cancelled(_)),
            "{pre_err:?}"
        );
        assert_eq!(hits.load(Ordering::SeqCst), 0);

        let (hdr_tx, hdr_rx) = watch::channel(false);
        let hdr_task = tokio::spawn({
            let client = client.clone();
            let dir = cache.path().to_path_buf();
            let url = format!("http://{addr}/headers-stall.png");
            async move {
                super::download_image_with_policy_cancelable(
                    &client,
                    &url,
                    &dir,
                    OutboundPolicy::AllowLoopbackForTests,
                    Some(&hdr_rx),
                )
                .await
            }
        });
        seen_rx.await?;
        hdr_tx.send(true)?;
        let hdr_err = tokio::time::timeout(Duration::from_secs(2), hdr_task)
            .await??
            .unwrap_err();
        assert!(
            matches!(hdr_err, MetadataError::Cancelled(_)),
            "{hdr_err:?}"
        );
        let _ = release_tx.send(());

        server.await??;
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        Ok(())
    }

    #[tokio::test]
    async fn download_image_cancelable_aborts_during_body_read() -> anyhow::Result<()> {
        use crate::error::MetadataError;
        use crate::provider::{OutboundPolicy, shared_http_client_with_policy};
        use std::time::Duration;
        use tokio::io::AsyncWriteExt;
        use tokio::net::TcpListener;
        use tokio::sync::{oneshot, watch};

        let cache = tempfile::tempdir()?;
        let client = shared_http_client_with_policy(
            None,
            Duration::from_secs(5),
            OutboundPolicy::AllowLoopbackForTests,
        )?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await?;
            let _ = read_test_http_head(&mut stream).await?;
            let _ = stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: image/png\r\nContent-Length: 4096\r\nConnection: close\r\n\r\n\x89PNG\r\n\x1a\n",
                )
                .await;
            let _ = stream.flush().await;
            let _ = started_tx.send(());
            let _ = release_rx.await;
            drop(stream);
            Ok::<_, std::io::Error>(())
        });

        let (tx, rx) = watch::channel(false);
        let task = tokio::spawn({
            let client = client.clone();
            let dir = cache.path().to_path_buf();
            let url = format!("http://{addr}/body-stall.png");
            async move {
                super::download_image_with_policy_cancelable(
                    &client,
                    &url,
                    &dir,
                    OutboundPolicy::AllowLoopbackForTests,
                    Some(&rx),
                )
                .await
            }
        });
        started_rx.await?;
        tx.send(true)?;
        let err = tokio::time::timeout(Duration::from_secs(2), task)
            .await??
            .unwrap_err();
        assert!(matches!(err, MetadataError::Cancelled(_)), "{err:?}");
        let _ = release_tx.send(());
        server.await??;
        Ok(())
    }

    #[tokio::test]
    async fn download_image_cancelable_aborts_while_waiting_on_decode_semaphore()
    -> anyhow::Result<()> {
        use crate::error::MetadataError;
        use std::sync::Arc;
        use std::time::Duration;
        use tokio::sync::{Semaphore, watch};

        let sem = Arc::new(Semaphore::new(1));
        let held = Arc::clone(&sem).acquire_owned().await?;
        let (tx, rx) = watch::channel(false);
        let png = valid_test_png()?;

        let waiter =
            super::run_bounded_image_decode_cancelable(png, Arc::clone(&sem), Some(&rx), |_| {
                panic!("cancelled waiter must not invoke blocking decode")
            });
        tokio::pin!(waiter);
        assert!(futures_util::poll!(&mut waiter).is_pending());

        tx.send(true)?;
        let err = tokio::time::timeout(Duration::from_secs(2), waiter)
            .await?
            .unwrap_err();
        assert!(matches!(err, MetadataError::Cancelled(_)), "{err:?}");
        drop(held);
        assert_eq!(sem.available_permits(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn download_image_cancelable_follower_cancel_does_not_cancel_leader() -> anyhow::Result<()>
    {
        use crate::error::MetadataError;
        use crate::provider::{OutboundPolicy, shared_http_client_with_policy};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;
        use tokio::net::TcpListener;
        use tokio::sync::{oneshot, watch};

        let cache = tempfile::tempdir()?;
        let client = shared_http_client_with_policy(
            None,
            Duration::from_secs(5),
            OutboundPolicy::AllowLoopbackForTests,
        )?;
        let png = valid_test_png()?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let hits = std::sync::Arc::new(AtomicUsize::new(0));
        let server_hits = std::sync::Arc::clone(&hits);
        let (seen_tx, seen_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await?;
            server_hits.fetch_add(1, Ordering::SeqCst);
            let _ = read_test_http_head(&mut stream).await?;
            let _ = seen_tx.send(());
            let _ = release_rx.await;
            write_png_response(&mut stream, &png).await?;
            Ok::<_, std::io::Error>(())
        });

        let url = format!("http://{addr}/follower-cancel.png");
        let leader = tokio::spawn({
            let client = client.clone();
            let url = url.clone();
            let dir = cache.path().to_path_buf();
            async move {
                super::download_image_with_policy_cancelable(
                    &client,
                    &url,
                    &dir,
                    OutboundPolicy::AllowLoopbackForTests,
                    None,
                )
                .await
            }
        });
        seen_rx.await?;

        let (ftx, frx) = watch::channel(false);
        let follower = super::download_image_with_policy_cancelable(
            &client,
            &url,
            cache.path(),
            OutboundPolicy::AllowLoopbackForTests,
            Some(&frx),
        );
        tokio::pin!(follower);
        assert!(futures_util::poll!(&mut follower).is_pending());
        ftx.send(true)?;
        let follower_err = tokio::time::timeout(Duration::from_secs(2), follower)
            .await?
            .unwrap_err();
        assert!(matches!(follower_err, MetadataError::Cancelled(_)));

        let _ = release_tx.send(());
        let leader_blob = tokio::time::timeout(Duration::from_secs(2), leader).await???;
        assert_eq!((leader_blob.width, leader_blob.height), (Some(3), Some(5)));
        server.await??;
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        Ok(())
    }

    #[tokio::test]
    async fn download_image_cancelable_leader_cancel_hands_off_to_waiter() -> anyhow::Result<()> {
        use crate::error::MetadataError;
        use crate::provider::{OutboundPolicy, shared_http_client_with_policy};
        use std::time::Duration;
        use tokio::net::TcpListener;
        use tokio::sync::{oneshot, watch};

        let cache = tempfile::tempdir()?;
        let client = shared_http_client_with_policy(
            None,
            Duration::from_secs(5),
            OutboundPolicy::AllowLoopbackForTests,
        )?;
        let png = valid_test_png()?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (first_seen_tx, first_seen_rx) = oneshot::channel();
        let (first_release_tx, first_release_rx) = oneshot::channel();

        let server = tokio::spawn(async move {
            let (mut s1, _) = listener.accept().await?;
            let _ = read_test_http_head(&mut s1).await?;
            let _ = first_seen_tx.send(());
            let _ = first_release_rx.await;
            drop(s1);

            let (mut s2, _) = listener.accept().await?;
            let _ = read_test_http_head(&mut s2).await?;
            write_png_response(&mut s2, &png).await?;
            Ok::<_, std::io::Error>(())
        });

        let url = format!("http://{addr}/leader-cancel.png");
        let (ltx, lrx) = watch::channel(false);
        let leader = tokio::spawn({
            let client = client.clone();
            let url = url.clone();
            let dir = cache.path().to_path_buf();
            async move {
                super::download_image_with_policy_cancelable(
                    &client,
                    &url,
                    &dir,
                    OutboundPolicy::AllowLoopbackForTests,
                    Some(&lrx),
                )
                .await
            }
        });
        first_seen_rx.await?;

        let follower = super::download_image_with_policy_cancelable(
            &client,
            &url,
            cache.path(),
            OutboundPolicy::AllowLoopbackForTests,
            None,
        );
        tokio::pin!(follower);
        assert!(futures_util::poll!(&mut follower).is_pending());

        ltx.send(true)?;
        let leader_err = tokio::time::timeout(Duration::from_secs(2), leader)
            .await??
            .unwrap_err();
        assert!(matches!(leader_err, MetadataError::Cancelled(_)));
        let _ = first_release_tx.send(());

        let elected_blob = tokio::time::timeout(Duration::from_secs(2), follower).await??;
        assert_eq!(
            (elected_blob.width, elected_blob.height),
            (Some(3), Some(5))
        );
        server.await??;
        Ok(())
    }

    #[tokio::test]
    async fn download_image_expired_token_404_never_poisons_valid_replacement_token()
    -> anyhow::Result<()> {
        use crate::error::MetadataError;
        use crate::provider::{OutboundPolicy, shared_http_client_with_policy};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::AsyncWriteExt;
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let png = valid_test_png()?;
        let hits = std::sync::Arc::new(AtomicUsize::new(0));
        let server_hits = std::sync::Arc::clone(&hits);

        let server = tokio::spawn(async move {
            // Request 1: expired token -> 404 Not Found.
            let (mut s1, _) = listener.accept().await?;
            server_hits.fetch_add(1, Ordering::SeqCst);
            let req1 = read_test_http_head(&mut s1).await?;
            assert!(req1.contains("token=EXPIRED_TOKEN_1"));
            s1.write_all(
                b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await?;

            // Request 2: valid replacement token on the exact same path -> 200 OK.
            let (mut s2, _) = listener.accept().await?;
            server_hits.fetch_add(1, Ordering::SeqCst);
            let req2 = read_test_http_head(&mut s2).await?;
            assert!(req2.contains("token=VALID_TOKEN_2"));
            write_png_response(&mut s2, &png).await?;
            Ok::<_, std::io::Error>(())
        });

        let client = shared_http_client_with_policy(
            None,
            std::time::Duration::from_secs(5),
            OutboundPolicy::AllowLoopbackForTests,
        )?;
        let cache = tempfile::tempdir()?;
        let expired_url = format!("http://{addr}/poster.png?token=EXPIRED_TOKEN_1");
        let valid_url = format!("http://{addr}/poster.png?token=VALID_TOKEN_2");

        // First request caches 404 for the expired token URL.
        assert!(matches!(
            super::download_image_with_policy(
                &client,
                &expired_url,
                cache.path(),
                OutboundPolicy::AllowLoopbackForTests,
            )
            .await,
            Err(MetadataError::NotFound(_))
        ));

        // Second request with a distinct valid token MUST NOT hit the expired token's 404 cache.
        let stored = super::download_image_with_policy(
            &client,
            &valid_url,
            cache.path(),
            OutboundPolicy::AllowLoopbackForTests,
        )
        .await?;
        assert_eq!((stored.width, stored.height), (Some(3), Some(5)));
        server.await??;
        assert_eq!(hits.load(Ordering::SeqCst), 2);

        // Repeating the expired token URL (even with a different `#fragment`) hits negative cache.
        let expired_with_frag = format!("{expired_url}#retry");
        assert!(matches!(
            super::download_image_with_policy(
                &client,
                &expired_with_frag,
                cache.path(),
                OutboundPolicy::AllowLoopbackForTests,
            )
            .await,
            Err(MetadataError::NotFound(_))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn tagged_image_from_bytes_async_handles_inline_and_offloaded_payloads()
    -> anyhow::Result<()> {
        let cache = tempfile::tempdir()?;
        let small = valid_test_png()?;
        let tagged_small = super::TaggedImage::from_bytes_async(small.clone()).await?;
        assert_eq!(tagged_small.tag(), image_content_tag(&small));
        let stored_small = tagged_small
            .store(cache.path(), Some("image/png"), Some("png"))
            .await?;
        assert_eq!(stored_small.tag, image_content_tag(&small));
        assert_eq!(tokio::fs::read(&stored_small.path).await?, small);

        let mut large = valid_test_png()?;
        large.resize(super::IMAGE_HASH_OFFLOAD_THRESHOLD_BYTES + 2048, 0x5a);
        let tagged_large =
            super::TaggedImage::from_bytes_async(std::sync::Arc::<[u8]>::from(large.clone()))
                .await?;
        assert_eq!(tagged_large.tag(), image_content_tag(&large));
        let stored_large = tagged_large
            .store(cache.path(), Some("image/png"), Some("png"))
            .await?;
        assert_eq!(stored_large.tag, image_content_tag(&large));
        assert_eq!(tokio::fs::read(&stored_large.path).await?, large);
        Ok(())
    }
}
