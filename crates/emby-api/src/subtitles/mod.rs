//! Shared subtitle resolution, extraction, caching and HTTP delivery.
mod cache;
mod extraction;

use crate::{ApiError, ApiResult, media_io::TempFileGuard, state::ApiState};
use axum::{
    body::Body,
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
pub(crate) use cache::read_subtitle_payload;
use emby_core::concurrency::lock_unpoisoned;
use emby_media::{
    process::media_command,
    strm::redact_media_urls_in_text,
    subtitle::{
        HlsSubtitleSegment as HlsSubtitleWindow, IndexedSubtitleCues, SubtitleFormat,
        SubtitleWindow, apply_subtitle_window, apply_vtt_timestamp_map, convert_file,
        embedded_delivery_extension, subtitle_mime,
    },
};
use extraction::resolve_subtitle_path;
pub(crate) use extraction::{cached_extraction, extraction_command, subtitle_io_error_response};
#[cfg(test)]
pub(crate) use extraction::{
    extract_embedded_subtitle_to_cache, is_text_subtitle_stream, subtitle_output_format,
};
use serde_json::Value;
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, LazyLock, Mutex as StdMutex},
    time::SystemTime,
};
use uuid::Uuid;
pub(crate) enum SubtitleRequest {
    Direct {
        format: String,
        window: SubtitleWindow,
    },
    Hls(HlsSubtitleWindow),
}

impl SubtitleRequest {
    fn format(&self) -> &str {
        match self {
            Self::Direct { format, .. } => format,
            Self::Hls(_) => "vtt",
        }
    }

    fn render_direct(
        format: String,
        window: SubtitleWindow,
        path: &str,
        data: Vec<u8>,
    ) -> ApiResult<(Vec<u8>, &'static str)> {
        let data = convert_file(data, path, &format)?;
        let data = apply_subtitle_window(data, &format, window);
        let data = apply_vtt_timestamp_map(data, &format, window);
        Ok((data, subtitle_mime(&format)))
    }
}

pub(crate) async fn serve_resolved_subtitle(
    state: &ApiState,
    row: &emby_db::models::MediaItemRow,
    source: Option<&Value>,
    index: i32,
    request: SubtitleRequest,
    include_body: bool,
) -> Response {
    let path = match resolve_subtitle_path(state, row, source, index, request.format()).await {
        Ok(path) => path,
        Err(error) => return error.into_response(),
    };
    serve_subtitle_file(&path, request, include_body).await
}

pub(crate) async fn serve_subtitle_file(
    path: &str,
    request: SubtitleRequest,
    include_body: bool,
) -> Response {
    let (data, mime) = match read_subtitle_payload(path, request).await {
        Ok(payload) => payload,
        Err(ApiError::IoError(error)) => {
            return subtitle_io_error_response(path, "Subtitle file not found", error);
        }
        Err(error) => return error.into_response(),
    };
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, mime)
        .header(header::CONTENT_LENGTH, data.len())
        .body(if include_body {
            Body::from(data)
        } else {
            Body::empty()
        })
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

pub(crate) fn selected_media_source<'a>(
    media_sources: &'a Value,
    canonical_primary_id: &str,
    requested_id: &str,
) -> Option<&'a Value> {
    let sources = media_sources.as_array()?;
    sources
        .iter()
        .find(|source| source.get("Id").and_then(Value::as_str) == Some(requested_id))
        .or_else(|| {
            (requested_id == canonical_primary_id)
                .then(|| sources.first())
                .flatten()
        })
}

/// The canonical ID is valid even if no independent source JSON was persisted.
pub(crate) fn match_media_source<'a>(
    sources: &'a Value,
    item_id: i64,
    requested: &str,
) -> Option<Option<&'a Value>> {
    let primary = format!("mediasource_{item_id}");
    let source = selected_media_source(sources, &primary, requested);
    (source.is_some() || requested == primary).then_some(source)
}
