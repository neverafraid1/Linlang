//! Unified filesystem I/O classification and Fail-Closed HTTP error mapping.
//!
//! On NAS / FUSE / network mounts (such as CloudDrive2), transient I/O errors
//! (`EIO`, `ENOTCONN`, `ESTALE`, `EACCES`, `EMFILE`) are operational realities
//! rather than proof that a file was deleted.
//!
//! Callers MUST strictly separate:
//! - [`LocalFileProbe::Missing`] (`ErrorKind::NotFound` or non-regular file):
//!   safe to return `404` or prune stale DB references.
//! - [`LocalFileProbe::Unavailable`] (all other I/O errors): Fail-Closed—log a
//!   warning, NEVER delete database references, and return `503 Service
//!   Unavailable`.

pub(crate) use emby_catalog::item_dto::container_to_mime;
#[cfg(test)]
use emby_catalog::item_dto::media_mime_type;
use std::io::ErrorKind;
use std::path::Path;

use crate::range::RangePlan;
use emby_app::delivery::Delivery;

use axum::{
    body::Body,
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};

/// Read buffer capacity for high-throughput media streaming, downloads, HLS
/// segments, and backup transfers. Using 256 KiB instead of `ReaderStream`'s
/// 4 KiB default cuts Tokio blocking-pool dispatches and `read()` syscalls by
/// 64× under 100+ concurrent video streams.
pub(crate) const MEDIA_STREAM_BUFFER_BYTES: usize = 256 * 1024;

/// Result of inspecting a local file path before serving or pruning DB state.
#[derive(Debug)]
pub(crate) enum LocalFileProbe {
    /// Regular file exists and is accessible.
    File(std::fs::Metadata),
    /// Definitively absent (`NotFound`) or replaced by a non-file entry.
    /// ONLY this variant may trigger `404` or database reference cleanup.
    Missing,
    /// Storage, mount, permission, or descriptor error. Must Fail-Closed.
    Unavailable(std::io::Error),
}

/// Inspect a local file path without collapsing transient I/O faults into
/// "missing".
pub(crate) async fn probe_local_file(path: &Path) -> LocalFileProbe {
    match tokio::fs::metadata(path).await {
        Ok(metadata) if metadata.is_file() => LocalFileProbe::File(metadata),
        Ok(_) => LocalFileProbe::Missing,
        Err(error) if error.kind() == ErrorKind::NotFound => LocalFileProbe::Missing,
        Err(error) => LocalFileProbe::Unavailable(error),
    }
}

/// Map a filesystem `std::io::Error` to an HTTP response, returning the
/// caller's `404` response ONLY on `ErrorKind::NotFound`.
pub(crate) fn file_io_error_response(
    path: &str,
    resource: &'static str,
    op: &'static str,
    not_found_response: impl FnOnce() -> Response,
    error: std::io::Error,
) -> Response {
    match error.kind() {
        ErrorKind::NotFound => not_found_response(),
        ErrorKind::InvalidData => {
            tracing::warn!(path, resource, op, %error, "Corrupt or invalid media/cache file");
            (StatusCode::INTERNAL_SERVER_ERROR, "Invalid media file").into_response()
        }
        kind => {
            tracing::warn!(
                path,
                resource,
                op,
                ?kind,
                %error,
                "Storage I/O error while accessing file"
            );
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "Media file temporarily unavailable",
            )
                .into_response()
        }
    }
}

/// Standardized `503 Service Unavailable` response for transient image storage
/// I/O errors.
pub(crate) fn image_unavailable_response(
    path: &str,
    op: &'static str,
    error: &std::io::Error,
) -> Response {
    tracing::warn!(
        path,
        op,
        kind = ?error.kind(),
        %error,
        "Storage I/O error while serving image"
    );
    (
        StatusCode::SERVICE_UNAVAILABLE,
        "Image temporarily unavailable",
    )
        .into_response()
}

pub(crate) fn is_image_data_error(kind: ErrorKind) -> bool {
    matches!(
        kind,
        ErrorKind::InvalidData | ErrorKind::UnexpectedEof | ErrorKind::Other
    )
}

/// Map an `image::ImageError` during on-demand rendering without disguising
/// transient storage errors or worker failures as `404 Not Found`.
pub(crate) fn image_render_error_response(path: &str, error: image::ImageError) -> Response {
    match error {
        image::ImageError::IoError(io_error) if io_error.kind() == ErrorKind::NotFound => {
            (StatusCode::NOT_FOUND, "Image not found").into_response()
        }
        image::ImageError::IoError(io_error) if is_image_data_error(io_error.kind()) => {
            tracing::warn!(path, kind = ?io_error.kind(), error = %io_error, "Cannot render stored image");
            (StatusCode::INTERNAL_SERVER_ERROR, "Failed to render image").into_response()
        }
        image::ImageError::IoError(io_error) => {
            image_unavailable_response(path, "render_read", &io_error)
        }
        other => {
            tracing::warn!(path, error = %other, "Cannot decode or render stored image");
            (StatusCode::INTERNAL_SERVER_ERROR, "Failed to render image").into_response()
        }
    }
}

pub(crate) async fn serve_local_media(
    path: &str,
    content_type: &str,
    headers: HeaderMap,
    disposition: Option<String>,
) -> Result<Response, (&'static str, std::io::Error)> {
    use tokio::io::{AsyncReadExt, AsyncSeekExt};
    use tokio_util::io::ReaderStream;

    // Derive the response length from the opened file. A scanner or another
    // process can replace the directory entry while the request is in flight.
    let mut options = tokio::fs::File::options();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NONBLOCK);
    let mut file = options.open(path).await.map_err(|e| ("open", e))?;
    let metadata = file.metadata().await.map_err(|e| ("metadata", e))?;
    if !metadata.is_file() {
        return Err((
            "open",
            std::io::Error::new(ErrorKind::NotFound, "No regular media file"),
        ));
    }
    let plan = match RangePlan::from_headers(&headers, metadata.len()) {
        Ok(plan) => plan,
        Err(error) => return Ok(error.into_response()),
    };
    if let Some(start) = plan.start {
        file.seek(std::io::SeekFrom::Start(start))
            .await
            .map_err(|e| ("seek", e))?;
    }
    let body = Body::from_stream(ReaderStream::with_capacity(
        file.take(plan.length),
        MEDIA_STREAM_BUFFER_BYTES,
    ));
    let mut response = plan.response(content_type, body);
    if let Some(value) = disposition {
        response.headers_mut().insert(
            header::CONTENT_DISPOSITION,
            value.parse().map_err(|e| {
                (
                    "disposition",
                    std::io::Error::new(ErrorKind::InvalidInput, e),
                )
            })?,
        );
    }
    Ok(response)
}

pub(crate) async fn relay_remote_media(
    relay: &Delivery,
    url: &str,
    fallback_content_type: &str,
    headers: HeaderMap,
    disposition: Option<String>,
    head: bool,
) -> Response {
    let range_header = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
    match relay.relay(url, range_header, head).await {
        Ok(remote) => {
            let status = StatusCode::from_u16(remote.status).unwrap_or(StatusCode::BAD_GATEWAY);
            if status == StatusCode::RANGE_NOT_SATISFIABLE {
                // Preserve the authoritative length without echoing a provider error document.
                let mut response = Response::builder().status(status);
                if let Some(range) = remote.content_range {
                    response = response.header(header::CONTENT_RANGE, range);
                }
                return response
                    .body(Body::empty())
                    .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response());
            }
            let content_type = if remote.content_type.trim().is_empty() {
                fallback_content_type.to_string()
            } else {
                remote.content_type
            };
            let mut builder = Response::builder()
                .status(status)
                .header(header::CONTENT_TYPE, content_type)
                .header(header::ACCEPT_RANGES, "bytes");
            if let Some(value) = disposition {
                builder = builder.header(header::CONTENT_DISPOSITION, value);
            }
            if let Some(len) = remote.content_length {
                builder = builder.header(header::CONTENT_LENGTH, len.to_string());
            }
            if let Some(range) = remote.content_range {
                builder = builder.header(header::CONTENT_RANGE, range);
            }
            builder
                .body(if head {
                    Body::empty()
                } else {
                    Body::from_stream(remote.stream)
                })
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
        Err(_) => (StatusCode::BAD_GATEWAY, "Remote STRM source unavailable").into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::{
        LocalFileProbe, file_io_error_response, image_render_error_response, probe_local_file,
    };
    use axum::{http::StatusCode, response::IntoResponse};
    use std::io::ErrorKind;

    #[tokio::test]
    async fn probe_local_file_distinguishes_file_missing_and_directory() {
        let dir = std::env::temp_dir().join(format!("linlang-media-io-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("poster.jpg");
        std::fs::write(&file, b"img").unwrap();
        let missing = dir.join("missing.jpg");

        assert!(matches!(
            probe_local_file(&file).await,
            LocalFileProbe::File(_)
        ));
        assert!(matches!(
            probe_local_file(&missing).await,
            LocalFileProbe::Missing
        ));
        assert!(matches!(
            probe_local_file(&dir).await,
            LocalFileProbe::Missing
        ));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn file_io_error_maps_only_not_found_to_404() {
        let not_found = file_io_error_response(
            "/media/a.mkv",
            "media",
            "open",
            || (StatusCode::NOT_FOUND, "missing").into_response(),
            std::io::Error::new(ErrorKind::NotFound, "no such file"),
        );
        assert_eq!(not_found.status(), StatusCode::NOT_FOUND);

        let eio = file_io_error_response(
            "/media/a.mkv",
            "media",
            "open",
            || (StatusCode::NOT_FOUND, "missing").into_response(),
            std::io::Error::new(ErrorKind::PermissionDenied, "eacces"),
        );
        assert_eq!(eio.status(), StatusCode::SERVICE_UNAVAILABLE);

        let corrupt = file_io_error_response(
            "/media/a.srt",
            "subtitle",
            "read",
            || (StatusCode::NOT_FOUND, "missing").into_response(),
            std::io::Error::new(ErrorKind::InvalidData, "bad utf8"),
        );
        assert_eq!(corrupt.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[test]
    fn image_render_error_maps_only_not_found_io_error_to_404() {
        let not_found = image_render_error_response(
            "/cache/a.jpg",
            image::ImageError::IoError(std::io::Error::new(ErrorKind::NotFound, "gone")),
        );
        assert_eq!(not_found.status(), StatusCode::NOT_FOUND);

        let denied = image_render_error_response(
            "/cache/a.jpg",
            image::ImageError::IoError(std::io::Error::new(ErrorKind::PermissionDenied, "eacces")),
        );
        assert_eq!(denied.status(), StatusCode::SERVICE_UNAVAILABLE);

        let too_large = image_render_error_response(
            "/cache/a.jpg",
            image::ImageError::IoError(std::io::Error::new(ErrorKind::InvalidData, "too large")),
        );
        assert_eq!(too_large.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[test]
    fn container_and_media_mime_mapping_is_consistent() {
        use super::{container_to_mime, media_mime_type};
        assert_eq!(container_to_mime("mkv"), "video/x-matroska");
        assert_eq!(container_to_mime("matroska,webm"), "video/x-matroska");
        assert_eq!(container_to_mime("mp4"), "video/mp4");
        assert_eq!(container_to_mime("unknown"), "application/octet-stream");
        assert_eq!(
            media_mime_type(Some("strm"), Some("/media/movie.strm")),
            None
        );
        assert_eq!(
            media_mime_type(None, Some("/media/episode.mkv")),
            Some("video/x-matroska")
        );
        assert_eq!(
            media_mime_type(Some("matroska,webm"), None),
            Some("video/x-matroska")
        );
    }
}
