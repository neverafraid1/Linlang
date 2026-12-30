use super::*;

pub(super) async fn get_attachment_stream(
    State(state): State<crate::state::SubtitleState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((id, media_source_id, index)): Path<(String, String, i32)>,
) -> Response {
    let Some(item_id) = parse_media_id(&id) else {
        return (StatusCode::BAD_REQUEST, "Invalid item ID").into_response();
    };
    let row = match subtitle_source(&state, &auth, item_id, &media_source_id).await {
        Ok(row) => row,
        Err(response) => return *response,
    };

    match resolve_attachment(&state, &row, index).await {
        Ok((path, filename)) => serve_attachment_file(&path.to_string_lossy(), &filename).await,
        Err(emby_app::AppError::NotFound(_)) => {
            (StatusCode::NOT_FOUND, "Attachment stream not found").into_response()
        }
        Err(error) => {
            tracing::warn!(item_id = %id, index, %error, "Attachment stream extraction failed");
            ApiError::from(error).into_response()
        }
    }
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
