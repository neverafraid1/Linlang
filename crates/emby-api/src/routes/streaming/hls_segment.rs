use super::*;
use emby_app::streaming::{HlsSegments, SegmentLookup};
impl axum::extract::FromRef<ApiState> for HlsSegments {
    fn from_ref(state: &ApiState) -> Self {
        Self::new(
            emby_catalog::access::CatalogAccess::new(state.db.clone(), state.authorization.clone()),
            state.media_cache.clone(),
            state.transcode_manager.clone(),
        )
    }
}

/// Preserve Emby's ID and policy errors for requests without a tracked output.
#[allow(clippy::result_large_err)]
async fn validate_untracked_hls_request(
    state: &HlsSegments,
    auth: &AuthenticatedUser,
    id: &str,
    query: &StreamQuery,
) -> Result<Option<i64>, Response> {
    let source = normalized_media_source_id(query);
    if parse_media_id(id).is_none() && source.is_none() {
        return Ok(None);
    }
    let (version_id, _, permissions) =
        resolve_streaming_item(state.catalog_access(), auth, id, source.as_deref()).await?;
    if let Some(denial) = media_playback_denial(state.catalog_access(), auth, &permissions).await {
        return Err(denial);
    }
    Ok(Some(version_id))
}

pub(super) async fn fixed_hls_segment(
    method: Method,
    State(state): State<HlsSegments>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((id, segment_id)): Path<(String, String)>,
    Query(q): Query<StreamQuery>,
    extension: &str,
    content_type: &str,
) -> Response {
    serve_hls_segment(
        &state,
        &auth,
        &id,
        &q,
        &format!("{segment_id}{extension}"),
        content_type,
        false,
        method != Method::HEAD,
    )
    .await
}

pub(super) async fn hls_segment_dynamic(
    method: Method,
    State(state): State<HlsSegments>,
    Extension(auth): Extension<AuthenticatedUser>,
    State(subtitles): State<crate::state::SubtitleState>,
    OriginalUri(uri): OriginalUri,
    Path((id, playlist_id, segment_file)): Path<(String, String, String)>,
    Query(q): Query<StreamQuery>,
) -> Response {
    let include_body = method != Method::HEAD;
    if playlist_id.eq_ignore_ascii_case("subs") {
        return serve_hls_subtitle_segment(&subtitles, &auth, &id, &segment_file, &q, include_body)
            .await;
    }
    let (_, segment_container) = match split_hls_segment_file(&segment_file) {
        Some(parts) => parts,
        None => {
            return match validate_untracked_hls_request(&state, &auth, &id, &q).await {
                Err(response) => response,
                Ok(None) => missing_dynamic_hls_segment_response(include_body),
                Ok(Some(_)) => {
                    if include_body {
                        crate::router::emby_file_not_found_response(uri.path())
                    } else {
                        crate::router::emby_file_not_found_head_response(uri.path())
                    }
                }
            };
        }
    };
    let content_type = container_to_mime(segment_container);
    serve_hls_segment(
        &state,
        &auth,
        &id,
        &q,
        &segment_file,
        content_type,
        true,
        include_body,
    )
    .await
}

pub(super) fn split_hls_segment_file(segment_file: &str) -> Option<(&str, &str)> {
    if segment_file.contains('/') {
        return None;
    }
    segment_file.rsplit_once('.')
}

async fn serve_hls_segment_file(
    path: &std::path::Path,
    content_type: &str,
    dynamic_hls: bool,
    include_body: bool,
) -> Response {
    if include_body {
        match tokio::fs::File::open(path).await {
            Ok(file) => {
                let content_length = file.metadata().await.ok().map(|meta| meta.len());
                let stream =
                    ReaderStream::with_capacity(file, crate::media_io::MEDIA_STREAM_BUFFER_BYTES);
                let mut builder = Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, content_type);
                if let Some(len) = content_length {
                    builder = builder.header(header::CONTENT_LENGTH, len.to_string());
                }
                builder
                    .body(Body::from_stream(stream))
                    .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                hls_segment_not_found_response(dynamic_hls, true)
            }
            Err(error) => {
                tracing::warn!(path = %path.display(), %error, "Failed to open HLS segment");
                StatusCode::INTERNAL_SERVER_ERROR.into_response()
            }
        }
    } else {
        match tokio::fs::metadata(path).await {
            Ok(metadata) => Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, content_type)
                .header(header::CONTENT_LENGTH, metadata.len().to_string())
                .body(Body::empty())
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                hls_segment_not_found_response(dynamic_hls, false)
            }
            Err(error) => {
                tracing::warn!(path = %path.display(), %error, "Failed to inspect HLS segment");
                StatusCode::INTERNAL_SERVER_ERROR.into_response()
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn serve_hls_segment(
    state: &HlsSegments,
    auth: &AuthenticatedUser,
    id: &str,
    q: &StreamQuery,
    segment_name: &str,
    content_type: &str,
    dynamic_hls: bool,
    include_body: bool,
) -> Response {
    let source = normalized_media_source_id(q);
    match state
        .resolve(auth.user_id, id, source.as_deref(), segment_name)
        .await
    {
        Ok(SegmentLookup::Tracked(Some(path))) => {
            serve_hls_segment_file(&path, content_type, dynamic_hls, include_body).await
        }
        Ok(SegmentLookup::Tracked(None)) => {
            hls_segment_not_found_response(dynamic_hls, include_body)
        }
        Ok(SegmentLookup::Mismatched) => hls_segment_not_found_response(false, include_body),
        Ok(SegmentLookup::Untracked) => {
            match validate_untracked_hls_request(state, auth, id, q).await {
                Err(response) => response,
                Ok(None) if !dynamic_hls => streaming_id_error(id),
                Ok(_) => hls_segment_not_found_response(dynamic_hls, include_body),
            }
        }
        Err(error) => ApiError::from(error).into_response(),
    }
}

fn missing_dynamic_hls_segment_response(include_body: bool) -> Response {
    if include_body {
        return (
            StatusCode::BAD_REQUEST,
            [(header::CONTENT_TYPE, "text/plain")],
            DYNAMIC_HLS_MISSING_SEGMENT_ERROR,
        )
            .into_response();
    }
    // Emby's `hls1` HEAD handler omits the body but retains the length of the
    // matching GET error payload.
    Response::builder()
        .status(StatusCode::BAD_REQUEST)
        .header(header::CONTENT_TYPE, "text/plain")
        .header(
            header::CONTENT_LENGTH,
            DYNAMIC_HLS_MISSING_SEGMENT_ERROR.len().to_string(),
        )
        .body(Body::empty())
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

pub(super) const MISSING_HLS_SUBTITLE_SEGMENT_ERROR: &str =
    "Exception of type 'MediaBrowser.Common.Extensions.ResourceNotFoundException' was thrown.";

pub(super) fn missing_hls_subtitle_segment_response(include_body: bool) -> Response {
    if include_body {
        return (
            StatusCode::NOT_FOUND,
            [(header::CONTENT_TYPE, "text/plain")],
            MISSING_HLS_SUBTITLE_SEGMENT_ERROR,
        )
            .into_response();
    }
    Response::builder()
        .status(StatusCode::NOT_FOUND)
        .header(header::CONTENT_TYPE, "text/plain")
        .header(
            header::CONTENT_LENGTH,
            MISSING_HLS_SUBTITLE_SEGMENT_ERROR.len().to_string(),
        )
        .body(Body::empty())
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn hls_segment_not_found_response(dynamic_hls: bool, include_body: bool) -> Response {
    if dynamic_hls {
        missing_dynamic_hls_segment_response(include_body)
    } else {
        (StatusCode::NOT_FOUND, "Segment not found").into_response()
    }
}
