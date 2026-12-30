use crate::state::SubtitleState;
use axum::{
    body::Body,
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
pub(crate) use emby_app::subtitles::SubtitleRequest;
#[cfg(test)]
use emby_app::subtitles::read_subtitle_payload;
use emby_app::{AppError, subtitles::read_resolved_subtitle};
use serde_json::Value;
pub(crate) fn subtitle_io_error_response(
    path: &str,
    not_found_message: &'static str,
    error: std::io::Error,
) -> Response {
    crate::media_io::file_io_error_response(
        path,
        "subtitle",
        "read",
        || (StatusCode::NOT_FOUND, not_found_message).into_response(),
        error,
    )
}

pub(crate) async fn serve_resolved_subtitle(
    state: &SubtitleState,
    row: &emby_app::delivery::DeliverySource,
    source: Option<&Value>,
    index: i32,
    request: SubtitleRequest,
    include_body: bool,
) -> Response {
    let (data, mime) = match read_resolved_subtitle(state, row, source, index, request).await {
        Ok(payload) => payload,
        Err(AppError::IoError(error)) => {
            return subtitle_io_error_response(
                row.play_path().unwrap_or("<subtitle>"),
                "Subtitle file not found",
                error,
            );
        }
        Err(error) => return crate::ApiError::from(error).into_response(),
    };
    subtitle_bytes_response(data, mime, include_body)
}

#[cfg(test)]
pub(crate) async fn serve_subtitle_file(
    path: &str,
    request: SubtitleRequest,
    include_body: bool,
) -> Response {
    let (data, mime) = match read_subtitle_payload(path, request).await {
        Ok(payload) => payload,
        Err(AppError::IoError(error)) => {
            return subtitle_io_error_response(path, "Subtitle file not found", error);
        }
        Err(error) => return crate::ApiError::from(error).into_response(),
    };
    subtitle_bytes_response(data, mime, include_body)
}

fn subtitle_bytes_response(data: Vec<u8>, mime: &'static str, include_body: bool) -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, mime)
        .header(header::CONTENT_LENGTH, data.len())
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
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
