use super::*;
use crate::media_io::{image_unavailable_response, is_image_data_error};
use crate::state::{CachedRenderedImage, InflightRenderJob, InflightRenderJoin, SharedRenderError};
use bytes::Bytes;
use std::io::{self, ErrorKind};

pub(super) fn quoted_etag(tag: &str) -> String {
    format!("\"{tag}\"")
}

pub(crate) fn image_response_builder(
    content_type: &str,
    etag_tag: &str,
    cache_control: &'static str,
    content_length: Option<u64>,
) -> axum::http::response::Builder {
    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::ETAG, quoted_etag(etag_tag))
        .header(header::CACHE_CONTROL, cache_control)
        .header(header::ACCEPT_RANGES, "bytes");
    if let Some(len) = content_length {
        builder = builder.header(header::CONTENT_LENGTH, len.to_string());
    }
    builder
}

pub(super) fn image_bytes_response(
    data: Bytes,
    mime: &str,
    etag_tag: &str,
    cache_control: &'static str,
    include_body: bool,
) -> Response {
    image_response_builder(mime, etag_tag, cache_control, Some(data.len() as u64))
        .body(if include_body {
            Body::from(data)
        } else {
            Body::empty()
        })
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

// runtime-guard: allow-blocking(spawn_blocking-image-reader)
pub(super) fn read_image_source_for_render_blocking(
    path: &FsPath,
    roots: &[PathBuf],
) -> io::Result<Vec<u8>> {
    let (mut file, length) = open_artwork(path, roots)?;
    if length > MAX_STORED_IMAGE_BYTES {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "image source exceeds the 64 MiB render limit",
        ));
    }
    let capacity = usize::try_from(length).unwrap_or(MAX_STORED_IMAGE_BYTES as usize);
    let mut data = Vec::with_capacity(capacity);
    // The file may grow between metadata and the read.
    (&mut file)
        .take(MAX_STORED_IMAGE_BYTES + 1)
        .read_to_end(&mut data)?;

    // Source artwork can total many gigabytes.  A resize needs the bytes only
    // for this request, so do not let a fast scroll pin every full-resolution
    // original in the container's page cache.  The rendered thumbnail and
    // client cache remain available for subsequent requests.
    #[cfg(target_os = "linux")]
    unsafe {
        let _ = libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED);
    }

    if data.len() as u64 > MAX_STORED_IMAGE_BYTES {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "image source exceeds the 64 MiB render limit",
        ));
    }
    Ok(data)
}

pub(super) fn rendered_image_cache_path(state: &ArtworkRoutes, canonical_key: &str) -> PathBuf {
    state
        .assets
        .cache_dir
        .join("images")
        .join("rendered")
        .join(canonical_key)
}

#[derive(Debug)]
pub(super) enum CachedVariantHit {
    Bytes(CachedRenderedImage),
    HeadOnly {
        content_length: u64,
        mime: &'static str,
    },
}

impl CachedVariantHit {
    pub(super) fn into_image_response(
        self,
        etag_tag: &str,
        cache_control: &'static str,
        include_body: bool,
    ) -> Response {
        match self {
            Self::Bytes(cached) => image_bytes_response(
                cached.bytes,
                cached.mime,
                etag_tag,
                cache_control,
                include_body,
            ),
            Self::HeadOnly {
                content_length,
                mime,
            } => image_response_builder(mime, etag_tag, cache_control, Some(content_length))
                .body(Body::empty())
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response()),
        }
    }
}

fn render_unavailable(error: io::Error) -> SharedRenderError {
    SharedRenderError::Unavailable {
        kind: error.kind(),
        message: error.to_string(),
    }
}

fn shared_render_error(
    error: image::ImageError,
    source_path: Option<PathBuf>,
) -> SharedRenderError {
    let image::ImageError::IoError(error) = error else {
        return SharedRenderError::Failed(error.to_string());
    };
    match error.kind() {
        ErrorKind::NotFound => SharedRenderError::NotFound { source_path },
        kind if is_image_data_error(kind) => SharedRenderError::InvalidData(error.to_string()),
        _ => render_unavailable(error),
    }
}

pub(super) fn shared_render_error_response(path: &str, error: SharedRenderError) -> Response {
    match error {
        SharedRenderError::NotFound { .. } => {
            (StatusCode::NOT_FOUND, "Image not found").into_response()
        }
        SharedRenderError::Unavailable { kind, message } => {
            image_unavailable_response(path, "render_read", &io::Error::new(kind, message))
        }
        SharedRenderError::Overloaded(message) => {
            tracing::warn!(path, error = %message, "Image render queue saturated");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "Image renderer temporarily overloaded",
            )
                .into_response()
        }
        SharedRenderError::InvalidData(message) | SharedRenderError::Failed(message) => {
            tracing::warn!(path, error = %message, "Cannot render image");
            (StatusCode::INTERNAL_SERVER_ERROR, "Failed to render image").into_response()
        }
    }
}

async fn read_disk_cache_for_get(
    state: &ArtworkRoutes,
    disk_path: &FsPath,
    expected_mime: &'static str,
) -> Result<Option<CachedRenderedImage>, SharedRenderError> {
    let root = state.assets.cache_dir.clone();
    let path = disk_path.to_owned();
    let read =
        tokio::task::spawn_blocking(move || read_image_source_for_render_blocking(&path, &[root]))
            .await
            .map_err(|error| render_unavailable(io::Error::other(error)))?;
    match read {
        Ok(data) => Ok(Some(CachedRenderedImage {
            bytes: Bytes::from(data),
            mime: expected_mime,
        })),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(render_unavailable(error)),
    }
}

type RenderResult<E = image::ImageError> = Result<(Vec<u8>, &'static str), E>;

pub(super) async fn render_or_fetch_cached_variant(
    state: &ArtworkRoutes,
    principal: AccessPrincipal,
    canonical_key: String,
    expected_mime: &'static str,
    include_body: bool,
    source_path: Option<PathBuf>,
    render_fn: impl FnOnce() -> RenderResult + Send + 'static,
) -> Result<CachedVariantHit, SharedRenderError> {
    if let Some(cached) = state.get_cached_rendered_image(&canonical_key) {
        return Ok(CachedVariantHit::Bytes(cached));
    }
    let disk_path = rendered_image_cache_path(state, &canonical_key);
    if !include_body {
        let path = disk_path.clone();
        let root = state.assets.cache_dir.clone();
        let opened =
            tokio::task::spawn_blocking(move || open_artwork(&path, &[root]).map(|(_, len)| len))
                .await
                .map_err(|error| render_unavailable(io::Error::other(error)))?;
        match opened {
            Ok(content_length) => {
                return Ok(CachedVariantHit::HeadOnly {
                    content_length,
                    mime: expected_mime,
                });
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(render_unavailable(error)),
        }
    } else if let Some(cached) = read_disk_cache_for_get(state, &disk_path, expected_mime).await? {
        state.insert_cached_rendered_image(canonical_key, cached.clone());
        return Ok(CachedVariantHit::Bytes(cached));
    }

    // Only authenticated requests may persist new rendered variants to disk.
    // Anonymous callers may still hit RAM/disk caches and coalesce in-flight work.
    let allow_disk_write = !matches!(principal, AccessPrincipal::AnonymousImage);
    // Only the HTTP future holds a waiter. The owner outlives its initiating
    // request once it starts, including when the result is too large for RAM.
    let (job, _waiter) = match state
        .join_or_start_inflight_render(canonical_key.clone(), allow_disk_write)?
    {
        InflightRenderJoin::Leader { job, waiter, entry } => {
            let state = state.clone();
            let Some(lease) = state.assets.try_acquire_render_lease() else {
                let error = SharedRenderError::Overloaded("Render admission closed".into());
                job.finish(Err(error.clone()));
                return Err(error);
            };
            let owner = job.clone();
            tokio::spawn(async move {
                run_inflight_render(
                    &state,
                    principal,
                    &owner,
                    canonical_key,
                    &disk_path,
                    expected_mime,
                    move || render_fn().map_err(|error| shared_render_error(error, source_path)),
                )
                .await;
                // Drop `entry` strictly after `persist_variant_to_disk` finishes so
                // `InflightEntryGuard::drop` advances `ImageState`'s generation only
                // once disk-cache publication and cleanup are complete.
                drop(entry);
                drop(lease);
            });
            (job, waiter)
        }
        InflightRenderJoin::Follower { job, waiter } => (job, waiter),
    };
    job.wait_result().await.map(CachedVariantHit::Bytes)
}

async fn run_inflight_render(
    state: &ArtworkRoutes,
    principal: AccessPrincipal,
    job: &InflightRenderJob,
    canonical_key: String,
    disk_path: &FsPath,
    expected_mime: &'static str,
    render_fn: impl FnOnce() -> RenderResult<SharedRenderError> + Send + 'static,
) {
    // Another leader may have published and exited between our miss and join.
    if let Some(cached) = state.get_cached_rendered_image(&canonical_key) {
        job.finish(Ok(cached));
        return;
    }
    match read_disk_cache_for_get(state, disk_path, expected_mime).await {
        Ok(Some(cached)) => {
            state.insert_cached_rendered_image(canonical_key, cached.clone());
            job.finish(Ok(cached));
            return;
        }
        Err(error) => {
            job.finish(Err(error));
            return;
        }
        Ok(None) => {}
    }

    let bucket = RenderBucket::from(principal);
    let permit = tokio::select! {
        biased;
        permit = state.images.remote.acquire_image_render_permit_for_bucket(bucket) => permit,
        _ = job.wait_until_cancelled() => return,
    };
    let permit = match permit {
        Ok(permit) => permit,
        Err(emby_app::AppError::ServiceUnavailable(message)) => {
            job.finish(Err(SharedRenderError::Overloaded(message)));
            return;
        }
        Err(error) => {
            job.finish(Err(SharedRenderError::Failed(error.to_string())));
            return;
        }
    };
    if !job.begin_running() {
        return;
    }
    let result = emby_app::image_store::spawn_image_task(permit, render_fn)
        .await
        .map_err(|error| SharedRenderError::Failed(error.to_string()))
        .flatten();
    match result {
        Ok((bytes, mime)) => {
            let cached = CachedRenderedImage {
                bytes: Bytes::from(bytes),
                mime,
            };
            state.insert_cached_rendered_image(canonical_key, cached.clone());
            let should_persist = job.finish(Ok(cached.clone()));
            if !should_persist {
                return;
            }
            persist_variant_to_disk(state, disk_path, cached.bytes).await;
        }
        Err(error) => {
            job.finish(Err(error));
        }
    }
}

async fn persist_variant_to_disk(state: &ArtworkRoutes, disk_path: &FsPath, bytes: Bytes) {
    let Some(_queue_permit) = state.try_acquire_rendered_image_disk_write_queue_permit() else {
        tracing::warn!(
            path = %disk_path.display(),
            "Rendered image disk-write queue saturated; skipping disk cache persistence"
        );
        return;
    };
    let _disk_permit = state.acquire_rendered_image_disk_write_permit().await;
    match emby_app::workers::persist_rendered_image_with_budget(
        disk_path.to_owned(),
        bytes,
        state.rendered_image_disk_cache_budget(),
    )
    .await
    {
        Ok(true) => {}
        Ok(false) => {
            tracing::debug!(
                path = %disk_path.display(),
                "Rendered image disk cache budget reached; skipping disk cache persistence"
            );
        }
        Err(error) => {
            tracing::warn!(
                path = %disk_path.display(),
                %error,
                "Cannot persist rendered image cache file"
            );
        }
    }
}

pub(super) enum PlaceholderImage {
    Library(i64),
    Person(String),
}

pub(super) async fn render_cached_placeholder_image(
    state: &ArtworkRoutes,
    principal: AccessPrincipal,
    placeholder: PlaceholderImage,
    tag: &str,
    q: &ImageQuery,
    request_headers: &HeaderMap,
    include_body: bool,
) -> Response {
    let dims = match placeholder {
        PlaceholderImage::Library(_) => (512, 288),
        PlaceholderImage::Person(_) => (300, 450),
    };
    let PreparedImageVariant {
        plan,
        key,
        etag_tag,
        cache_control,
    } = match PreparedImageVariant::prepare(Some(dims), "image/png", tag, q, request_headers) {
        Ok(variant) => variant,
        Err(response) => return *response,
    };
    let key = placeholder_key(tag, key);
    let mime = plan.output_mime("image/png");
    let result = render_or_fetch_cached_variant(
        state,
        principal,
        key,
        mime,
        include_body,
        None,
        move || {
            let image = match placeholder {
                PlaceholderImage::Library(id) => build_library_placeholder_image(id),
                PlaceholderImage::Person(seed) => build_person_placeholder_image(&seed),
            };
            render_dynamic_image_with_plan(image, plan)
        },
    )
    .await;
    match result {
        Ok(hit) => hit.into_image_response(&etag_tag, cache_control, include_body),
        Err(error) => shared_render_error_response("placeholder", error),
    }
}

pub(super) fn has_image_signature(body: &[u8]) -> bool {
    body.starts_with(&[0xff, 0xd8, 0xff])
        || body.starts_with(&[0x89, b'P', b'N', b'G'])
        || body.starts_with(b"GIF8")
        || (body.starts_with(b"RIFF") && body.get(8..12) == Some(b"WEBP"))
        || body.starts_with(b"BM")
}

const BASE64_DECODE_OFFLOAD_THRESHOLD_BYTES: usize = 64 * 1024;
const BASE64_DECODE_CHUNK_LEN: usize = 4096;

fn decode_base64_streaming(encoded: &str) -> ApiResult<Vec<u8>> {
    let invalid = || ApiError::ValidationError("Invalid or unsupported image payload".into());
    let mut chunk = [0u8; BASE64_DECODE_CHUNK_LEN];
    let mut chunk_len = 0usize;
    let mut decoded = Vec::with_capacity((encoded.len() / 4).saturating_mul(3) + 3);
    for ch in encoded.chars() {
        if ch.is_whitespace() {
            continue;
        }
        if !ch.is_ascii() {
            return Err(invalid());
        }
        if chunk_len == BASE64_DECODE_CHUNK_LEN {
            // More non-whitespace data follows, so padding in this full chunk
            // is invalid mid-stream padding.
            if chunk[BASE64_DECODE_CHUNK_LEN - 1] == b'=' {
                return Err(invalid());
            }
            general_purpose::STANDARD
                .decode_vec(&chunk[..BASE64_DECODE_CHUNK_LEN], &mut decoded)
                .map_err(|_| invalid())?;
            chunk_len = 0;
        }
        chunk[chunk_len] = ch as u8;
        chunk_len += 1;
    }
    if chunk_len > 0 {
        general_purpose::STANDARD
            .decode_vec(&chunk[..chunk_len], &mut decoded)
            .map_err(|_| invalid())?;
    }
    Ok(decoded)
}

pub(super) fn decode_uploaded_image_body(body: bytes::Bytes) -> ApiResult<bytes::Bytes> {
    if body.is_empty() {
        return Err(ApiError::ValidationError("Image payload is empty".into()));
    }
    if has_image_signature(&body) {
        return Ok(body);
    }
    let text = std::str::from_utf8(&body)
        .map_err(|_| ApiError::ValidationError("Invalid or unsupported image payload".into()))?;
    let mut encoded = text.trim();
    if let Some((prefix, payload)) = encoded.split_once(',')
        && prefix.contains(";base64")
    {
        encoded = payload.trim();
    }
    let decoded = decode_base64_streaming(encoded)?;
    if has_image_signature(&decoded) {
        Ok(decoded.into())
    } else {
        Err(ApiError::ValidationError(
            "Invalid or unsupported image payload".into(),
        ))
    }
}

pub(super) async fn decode_uploaded_image_body_async(
    body: bytes::Bytes,
) -> ApiResult<bytes::Bytes> {
    if body.is_empty() {
        return Err(ApiError::ValidationError("Image payload is empty".into()));
    }
    if has_image_signature(&body) {
        return Ok(body);
    }
    if body.len() <= BASE64_DECODE_OFFLOAD_THRESHOLD_BYTES {
        return decode_uploaded_image_body(body);
    }
    tokio::task::spawn_blocking(move || decode_uploaded_image_body(body))
        .await
        .map_err(|error| {
            ApiError::InternalError(format!("Image base64 decode task failed: {error}"))
        })?
}

pub(super) async fn fallback_library_image_response(
    state: &ArtworkRoutes,
    principal: AccessPrincipal,
    library_id: i64,
    include_body: bool,
    q: &ImageQuery,
    request_headers: &HeaderMap,
) -> Response {
    let tag = library_fallback_primary_image_tag(library_id);
    render_cached_placeholder_image(
        state,
        principal,
        PlaceholderImage::Library(library_id),
        &tag,
        q,
        request_headers,
        include_body,
    )
    .await
}

#[cfg(test)]
#[tokio::test]
async fn render_owner_blocks_drain_after_delivering_bytes() -> Result<(), Box<dyn std::error::Error>>
{
    let root = tempfile::tempdir()?;
    let app = crate::test_state(root.path());
    let state = ArtworkRoutes::new(app.artwork(app.remote_images()), app.browse())
        .with_rendered_image_disk_cache_budget(1024 * 1024);
    let mut permits = Vec::new();
    for _ in 0..8 {
        permits.push(
            state
                .acquire_rendered_image_disk_write_permit()
                .await
                .ok_or("write gate closed")?,
        );
    }
    let request = |key: &'static str| {
        render_or_fetch_cached_variant(
            &state,
            AccessPrincipal::UnboundAdminApiKey,
            key.to_owned(),
            "image/jpeg",
            true,
            None,
            || Ok((vec![42; 1024], "image/jpeg")),
        )
    };
    let key = "v2-lease.jpg";
    assert!(matches!(request(key).await, Ok(CachedVariantHit::Bytes(_))));
    app.jobs.maintenance.stop_workers();
    let drain = app.jobs.maintenance.drain_leases();
    tokio::pin!(drain);
    assert!(futures_util::poll!(&mut drain).is_pending());
    let Err(error) = request("v2-late.jpg").await else {
        panic!("late render accepted")
    };
    assert_eq!(
        shared_render_error_response("late", error).status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    drop(permits);
    drain.await;
    assert_eq!(
        tokio::fs::read(rendered_image_cache_path(&state, key)).await?,
        vec![42; 1024]
    );
    Ok(())
}
