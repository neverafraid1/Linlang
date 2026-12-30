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
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};

const INLINE_RELAY_CSP: &str = "default-src 'none'; sandbox";

/// Sanitize an upstream `Content-Type` for relayed media streams so an
/// attacker-controlled STRM target can never serve active web content
/// (`text/html`, `image/svg+xml`, XML, JavaScript) inline on our origin.
pub(crate) fn sanitize_relayed_media_content_type(upstream: &str, fallback: &str) -> String {
    if let Some(allowed) = allowed_media_mime_essence(upstream) {
        return allowed;
    }
    if let Some(allowed) = allowed_media_mime_essence(fallback) {
        return allowed;
    }
    "application/octet-stream".to_string()
}

fn allowed_media_mime_essence(raw: &str) -> Option<String> {
    let essence = raw.split(';').next()?.trim().to_ascii_lowercase();
    let (ty, sub) = essence.split_once('/')?;
    if ty.is_empty()
        || sub.is_empty()
        || !sub.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'+' | b'-')
        })
    {
        return None;
    }
    if sub.contains("xml") || sub.contains("html") || sub.contains("script") {
        return None;
    }
    let allowed = match ty {
        "video" | "audio" => true,
        "application" => matches!(
            sub,
            "octet-stream"
                | "mp4"
                | "ogg"
                | "mxf"
                | "vnd.apple.mpegurl"
                | "x-mpegurl"
                | "matroska"
                | "x-matroska"
        ),
        _ => false,
    };
    allowed.then_some(essence)
}

/// Build an RFC 6266 §4.3 `Content-Disposition: attachment` header value that
/// is always valid ASCII for HTTP headers:
/// - Clean ASCII filenames emit exact `attachment; filename="<name>"`
///   (preserving existing client and test expectations).
/// - Filenames containing non-ASCII characters (e.g. CJK fonts/subtitles) emit
///   an ASCII fallback plus RFC 5987 `filename*=UTF-8''<percent-encoded>`.
pub(crate) fn content_disposition_attachment(filename: &str) -> String {
    let cleaned: String = filename
        .chars()
        .filter(|ch| !ch.is_control() && !matches!(ch, '/' | '\\'))
        .map(|ch| if ch == '"' { '_' } else { ch })
        .collect();
    let cleaned = cleaned.trim();
    let effective = if cleaned.is_empty() {
        "attachment.bin"
    } else {
        cleaned
    };

    if effective
        .bytes()
        .all(|b| (0x20..=0x7E).contains(&b) && !matches!(b, b'"' | b'\\'))
    {
        return format!("attachment; filename=\"{effective}\"");
    }

    let ascii_fallback = build_ascii_filename_fallback(effective);
    let encoded = encode_rfc5987_value(effective);
    format!("attachment; filename=\"{ascii_fallback}\"; filename*=UTF-8''{encoded}")
}

fn build_ascii_filename_fallback(name: &str) -> String {
    let (stem, ext) = match name.rsplit_once('.') {
        Some((s, e))
            if !e.is_empty() && e.len() <= 16 && e.bytes().all(|b| b.is_ascii_alphanumeric()) =>
        {
            (s, Some(e))
        }
        _ => (name, None),
    };
    let mut ascii_stem = String::with_capacity(stem.len());
    let mut prev_underscore = false;
    for ch in stem.chars() {
        let safe = ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.');
        if safe {
            ascii_stem.push(ch);
            prev_underscore = ch == '_';
        } else if !prev_underscore {
            ascii_stem.push('_');
            prev_underscore = true;
        }
    }
    let trimmed = ascii_stem.trim_matches(['_', '.']);
    let base = if trimmed.is_empty() {
        "attachment"
    } else {
        trimmed
    };
    match ext {
        Some(ext) => format!("{base}.{ext}"),
        None => base.to_string(),
    }
}

fn encode_rfc5987_value(input: &str) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(input.len());
    for byte in input.as_bytes() {
        let is_attr_char = byte.is_ascii_alphanumeric()
            || matches!(
                byte,
                b'!' | b'#' | b'$' | b'&' | b'+' | b'-' | b'.' | b'^' | b'_' | b'`' | b'|' | b'~'
            );
        if is_attr_char {
            out.push(*byte as char);
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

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

async fn serve_opened_local_file(
    mut file: tokio::fs::File,
    total_len: u64,
    content_type: &str,
    headers: HeaderMap,
    disposition: Option<String>,
) -> Result<Response, (&'static str, std::io::Error)> {
    use tokio::io::{AsyncReadExt, AsyncSeekExt};
    use tokio_util::io::ReaderStream;

    let plan = match RangePlan::from_headers(&headers, total_len) {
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
    response.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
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

/// Serve a local media file directly from an already opened and FD-verified
/// [`emby_app::delivery::VerifiedLocalFile`] without reopening the path.
pub(crate) async fn serve_verified_local_media(
    verified: emby_app::delivery::VerifiedLocalFile,
    content_type: &str,
    headers: HeaderMap,
    disposition: Option<String>,
) -> Result<Response, (&'static str, std::io::Error)> {
    let total_len = verified.metadata.len();
    serve_opened_local_file(verified.file, total_len, content_type, headers, disposition).await
}

pub(crate) async fn serve_local_media(
    path: &str,
    content_type: &str,
    headers: HeaderMap,
    disposition: Option<String>,
) -> Result<Response, (&'static str, std::io::Error)> {
    // Derive the response length from the opened file. A scanner or another
    // process can replace the directory entry while the request is in flight.
    let mut options = tokio::fs::File::options();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NONBLOCK);
    let file = options.open(path).await.map_err(|e| ("open", e))?;
    let metadata = file.metadata().await.map_err(|e| ("metadata", e))?;
    if !metadata.is_file() {
        return Err((
            "open",
            std::io::Error::new(ErrorKind::NotFound, "No regular media file"),
        ));
    }
    serve_opened_local_file(file, metadata.len(), content_type, headers, disposition).await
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
                let mut response = Response::builder()
                    .status(status)
                    .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff");
                if let Some(range) = remote.content_range {
                    response = response.header(header::CONTENT_RANGE, range);
                }
                return response
                    .body(Body::empty())
                    .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response());
            }
            let content_type =
                sanitize_relayed_media_content_type(&remote.content_type, fallback_content_type);
            let mut builder = Response::builder()
                .status(status)
                .header(header::CONTENT_TYPE, content_type)
                .header(header::ACCEPT_RANGES, "bytes")
                .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff");
            if let Some(value) = disposition {
                builder = builder.header(header::CONTENT_DISPOSITION, value);
            } else {
                builder = builder.header(header::CONTENT_SECURITY_POLICY, INLINE_RELAY_CSP);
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

    #[test]
    fn relayed_media_mime_allowlist_blocks_active_web_types_and_preserves_media() {
        use super::sanitize_relayed_media_content_type;

        assert_eq!(
            sanitize_relayed_media_content_type(
                "video/mp4; charset=binary",
                "application/octet-stream"
            ),
            "video/mp4"
        );
        assert_eq!(
            sanitize_relayed_media_content_type("VIDEO/X-MATROSKA", "application/octet-stream"),
            "video/x-matroska"
        );
        assert_eq!(
            sanitize_relayed_media_content_type("audio/flac", "application/octet-stream"),
            "audio/flac"
        );
        for unsafe_mime in [
            "text/html",
            "text/html; charset=utf-8",
            "image/svg+xml",
            "application/xhtml+xml",
            "application/javascript",
            "text/xml",
            "video/svg+xml",
            "",
        ] {
            assert_eq!(
                sanitize_relayed_media_content_type(unsafe_mime, "video/x-matroska"),
                "video/x-matroska",
                "unsafe upstream mime {unsafe_mime:?} must fall back to safe media mime"
            );
            assert_eq!(
                sanitize_relayed_media_content_type(unsafe_mime, "text/html"),
                "application/octet-stream",
                "unsafe fallback must downgrade to application/octet-stream"
            );
        }
    }

    #[test]
    fn rfc6266_content_disposition_preserves_ascii_and_encodes_cjk_safely() {
        use super::content_disposition_attachment;
        use axum::http::HeaderValue;

        assert_eq!(
            content_disposition_attachment("guide.txt"),
            r#"attachment; filename="guide.txt""#
        );
        assert_eq!(
            content_disposition_attachment("font.ttf"),
            r#"attachment; filename="font.ttf""#
        );

        let cjk = content_disposition_attachment("思源黑体.otf");
        assert!(cjk.is_ascii(), "header must be pure ASCII: {cjk}");
        assert!(
            HeaderValue::from_str(&cjk).is_ok(),
            "CJK disposition must be a valid HTTP HeaderValue: {cjk}"
        );
        assert_eq!(
            cjk,
            "attachment; filename=\"attachment.otf\"; filename*=UTF-8''%E6%80%9D%E6%BA%90%E9%BB%91%E4%BD%93.otf"
        );

        let injected = content_disposition_attachment("evil\r\n\"name.srt");
        assert!(HeaderValue::from_str(&injected).is_ok());
        assert!(!injected.contains('\r') && !injected.contains('\n'));
    }
}
