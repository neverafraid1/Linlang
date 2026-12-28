use super::*;

pub(super) async fn get_attachment_stream(
    State(state): State<crate::state::SubtitleState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((id, media_source_id, index)): Path<(String, String, i32)>,
) -> Response {
    let Some(item_id) = parse_media_id(&id) else {
        return (StatusCode::BAD_REQUEST, "Invalid item ID").into_response();
    };
    let row = match require_item_media_source_access(
        state.catalog_access(),
        auth.user_id,
        item_id,
        Some(&media_source_id),
    )
    .await
    {
        Ok(row) => emby_app::delivery::DeliverySource::from(row),
        Err(e) => return crate::ApiError::from(emby_app::AppError::from(e)).into_response(),
    };

    let filename = attachment_file_name(&row, index);
    if let Some(path) = find_media_stream_path(&row, index, "Attachment") {
        return serve_attachment_file(&path, &filename).await;
    }
    match extract_attachment_to_cache(&state, &row, index, &filename).await {
        Ok(path) => serve_attachment_file(&path.to_string_lossy(), &filename).await,
        Err(emby_app::AppError::NotFound(_)) => {
            (StatusCode::NOT_FOUND, "Attachment stream not found").into_response()
        }
        Err(error) => {
            tracing::warn!(item_id = %id, index, %error, "Attachment stream extraction failed");
            ApiError::from(error).into_response()
        }
    }
}

fn find_media_stream_path(
    row: &emby_app::delivery::DeliverySource,
    index: i32,
    stream_type: &str,
) -> Option<String> {
    row.media_streams.as_array()?.iter().find_map(|stream| {
        let stream_index = stream.get("Index").and_then(|v| v.as_i64()).unwrap_or(-1);
        let current_type = stream.get("Type").and_then(|v| v.as_str()).unwrap_or("");
        if stream_index == index as i64 && current_type.eq_ignore_ascii_case(stream_type) {
            stream
                .get("Path")
                .and_then(|v| v.as_str())
                .filter(|v| !v.is_empty())
                .map(String::from)
        } else {
            None
        }
    })
}

pub(super) async fn serve_attachment_file(path: &str, filename: &str) -> Response {
    match tokio::fs::File::open(path).await {
        Ok(file) => {
            let metadata = match file.metadata().await {
                Ok(metadata) => metadata,
                Err(error) => {
                    return subtitle_io_error_response(path, "Attachment file not found", error);
                }
            };
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, attachment_mime(path))
                .header(
                    header::CONTENT_DISPOSITION,
                    format!("attachment; filename=\"{filename}\""),
                )
                .header(header::CONTENT_LENGTH, metadata.len().to_string())
                .body(Body::from_stream(tokio_util::io::ReaderStream::new(file)))
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
        Err(error) => subtitle_io_error_response(path, "Attachment file not found", error),
    }
}

fn attachment_file_name(row: &emby_app::delivery::DeliverySource, index: i32) -> String {
    let candidate = row.media_streams.as_array().and_then(|streams| {
        streams.iter().find_map(|stream| {
            let stream_index = stream.get("Index").and_then(|v| v.as_i64()).unwrap_or(-1);
            let stream_type = stream.get("Type").and_then(|v| v.as_str()).unwrap_or("");
            if stream_index == index as i64 && stream_type.eq_ignore_ascii_case("Attachment") {
                stream
                    .get("Path")
                    .and_then(|v| v.as_str())
                    .and_then(|path| std::path::Path::new(path).file_name()?.to_str())
                    .or_else(|| stream.get("Title").and_then(|v| v.as_str()))
                    .or_else(|| stream.get("DisplayTitle").and_then(|v| v.as_str()))
                    .map(String::from)
            } else {
                None
            }
        })
    });
    sanitize_attachment_filename(candidate.as_deref().unwrap_or("attachment.bin"))
}

pub(super) fn sanitize_attachment_filename(name: &str) -> String {
    let cleaned: String = name
        .chars()
        .map(|ch| match ch {
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '_',
            ch if ch.is_control() => '_',
            ch => ch,
        })
        .collect();
    let trimmed = cleaned.trim_matches('.').trim();
    if trimmed.is_empty() {
        "attachment.bin".into()
    } else {
        trimmed.to_string()
    }
}

fn attachment_mime(path: &str) -> &'static str {
    match std::path::Path::new(path)
        .extension()
        .and_then(|v| v.to_str())
        .map(|v| v.to_lowercase())
        .as_deref()
    {
        Some("ttf") => "font/ttf",
        Some("otf") => "font/otf",
        Some("woff") => "font/woff",
        Some("woff2") => "font/woff2",
        Some("jpg") | Some("jpeg") => "image/jpeg",
        Some("png") => "image/png",
        _ => "application/octet-stream",
    }
}
