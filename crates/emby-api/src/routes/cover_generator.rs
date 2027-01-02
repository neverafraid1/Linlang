//! Administrator-only HTTP routes for the library & collection cover generator
//! (`/Linlang/CoverGenerator/*`).

use crate::error::{ApiError, ApiResult};
use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::{DefaultBodyLimit, FromRequest, Multipart, Path, Request, State},
    http::{HeaderValue, StatusCode, header},
    middleware::from_fn,
    response::Response,
    routing::{delete, get, post},
};
use emby_app::cover_generator::{
    BatchGenerateParams, MAX_FONT_FILE_BYTES, batch_outcome_to_dto, build_config_response,
    delete_custom_font, font_info_to_dto, generate_and_apply_cover, generate_batch_covers,
    generate_request_to_params, generated_outcome_to_dto, list_fonts as list_available_cover_fonts,
    list_targets, load_config, preview_request_to_params, preview_target_cover, save_custom_font,
    update_config as save_updated_config,
};
use emby_dto::admin::cover_generator::{
    CoverBatchGenerateRequest, CoverBatchGenerateResponse, CoverFontInfoDto,
    CoverFontUploadResponse, CoverGenerateRequest, CoverGenerateResponse,
    CoverGeneratorConfigResponse, CoverPreviewRequest, UpdateCoverGeneratorConfigRequest,
};
use futures_util::{Stream, StreamExt};

use crate::access::require_admin_layer;
use emby_app::image_store::ImageStore;

/// Allow headroom above `MAX_FONT_FILE_BYTES` (25 MiB) for multipart boundaries
/// while strictly bounding request memory.
const MAX_FONT_UPLOAD_BODY_BYTES: usize = 35 * 1024 * 1024;
const MAX_FILENAME_FIELD_BYTES: usize = 512;

pub fn router() -> Router<ImageStore> {
    let font_routes = Router::new()
        .route(
            "/Linlang/CoverGenerator/Fonts",
            get(list_fonts).post(upload_font),
        )
        .layer(DefaultBodyLimit::max(MAX_FONT_UPLOAD_BODY_BYTES));

    Router::new()
        .route(
            "/Linlang/CoverGenerator/Config",
            get(get_config).post(update_config),
        )
        .route("/Linlang/CoverGenerator/Preview", post(preview_cover))
        .route("/Linlang/CoverGenerator/Generate", post(generate_cover))
        .route(
            "/Linlang/CoverGenerator/GenerateBatch",
            post(generate_batch),
        )
        .route(
            "/Linlang/CoverGenerator/Fonts/{filename}",
            delete(delete_font),
        )
        .merge(font_routes)
        .route_layer(from_fn(require_admin_layer))
}

async fn get_config(
    State(state): State<ImageStore>,
) -> ApiResult<Json<CoverGeneratorConfigResponse>> {
    let cfg = load_config(&state).await?;
    let targets = list_targets(&state, &cfg).await?;
    let fonts = list_available_cover_fonts(state.data_dir()).await?;
    Ok(Json(build_config_response(&cfg, targets, fonts)))
}

async fn update_config(
    State(state): State<ImageStore>,
    Json(body): Json<UpdateCoverGeneratorConfigRequest>,
) -> ApiResult<Json<CoverGeneratorConfigResponse>> {
    let cfg = save_updated_config(&state, body).await?;
    let targets = list_targets(&state, &cfg).await?;
    let fonts = list_available_cover_fonts(state.data_dir()).await?;
    Ok(Json(build_config_response(&cfg, targets, fonts)))
}

async fn preview_cover(
    State(state): State<ImageStore>,
    Json(body): Json<CoverPreviewRequest>,
) -> ApiResult<Response> {
    let params = preview_request_to_params(body)?;
    let rendered = preview_target_cover(&state, params).await?;

    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, rendered.content_type)
        .header(header::CACHE_CONTROL, "no-store")
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .header(header::CONTENT_LENGTH, rendered.bytes.len().to_string());

    if let Ok(palette_val) = HeaderValue::from_str(&rendered.palette_hex) {
        builder = builder.header("x-cover-palette", palette_val);
    }
    if let Ok(width_val) = HeaderValue::from_str(&rendered.width.to_string()) {
        builder = builder.header("x-cover-width", width_val);
    }
    if let Ok(height_val) = HeaderValue::from_str(&rendered.height.to_string()) {
        builder = builder.header("x-cover-height", height_val);
    }

    builder.body(Body::from(rendered.bytes)).map_err(|error| {
        ApiError::InternalError(format!("Failed to build preview response: {error}"))
    })
}

async fn generate_cover(
    State(state): State<ImageStore>,
    Json(body): Json<CoverGenerateRequest>,
) -> ApiResult<Json<CoverGenerateResponse>> {
    let params = generate_request_to_params(body)?;
    let outcome = generate_and_apply_cover(&state, params).await?;
    Ok(Json(generated_outcome_to_dto(outcome)))
}

async fn generate_batch(
    State(state): State<ImageStore>,
    Json(body): Json<CoverBatchGenerateRequest>,
) -> ApiResult<Json<CoverBatchGenerateResponse>> {
    let outcome = generate_batch_covers(
        &state,
        BatchGenerateParams {
            target_keys: body.target_keys,
            force: body.force,
        },
        None,
        None,
    )
    .await?;
    Ok(Json(batch_outcome_to_dto(outcome)))
}

async fn list_fonts(State(state): State<ImageStore>) -> ApiResult<Json<Vec<CoverFontInfoDto>>> {
    let fonts = list_available_cover_fonts(state.data_dir()).await?;
    Ok(Json(fonts.into_iter().map(font_info_to_dto).collect()))
}

async fn upload_font(
    State(state): State<ImageStore>,
    request: Request,
) -> ApiResult<Json<CoverFontUploadResponse>> {
    let (filename, bytes) = extract_multipart_font_upload(request).await?;
    let saved = save_custom_font(state.data_dir(), &filename, bytes).await?;
    Ok(Json(CoverFontUploadResponse {
        font: font_info_to_dto(saved),
    }))
}

async fn delete_font(
    State(state): State<ImageStore>,
    Path(filename): Path<String>,
) -> ApiResult<StatusCode> {
    delete_custom_font(&state, &filename).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn extract_multipart_font_upload(request: Request) -> ApiResult<(String, Vec<u8>)> {
    let mut form = Multipart::from_request(request, &())
        .await
        .map_err(|error| {
            ApiError::ValidationError(format!("Invalid multipart font upload: {error}"))
        })?;

    let mut text_filename: Option<String> = None;
    let mut file_filename: Option<String> = None;
    let mut file_bytes: Option<Vec<u8>> = None;

    while let Some(field) = form.next_field().await.map_err(|error| {
        ApiError::ValidationError(format!("Cannot read font upload field: {error}"))
    })? {
        let is_filename_field = field.file_name().is_none()
            && field
                .name()
                .is_some_and(|name| name.eq_ignore_ascii_case("filename"));
        if is_filename_field {
            let raw = read_bounded_stream(field, MAX_FILENAME_FIELD_BYTES).await?;
            let parsed = String::from_utf8(raw).map_err(|_| {
                ApiError::ValidationError("Font filename field must be valid UTF-8".into())
            })?;
            let trimmed = parsed.trim();
            if !trimmed.is_empty() {
                text_filename = Some(trimmed.to_string());
            }
            continue;
        }
        let is_file_field = field.file_name().is_some()
            || field
                .name()
                .is_some_and(|name| name.eq_ignore_ascii_case("file"));
        if !is_file_field {
            continue;
        }
        if file_bytes.is_some() {
            return Err(ApiError::ValidationError(
                "Expected a single font file in multipart upload".into(),
            ));
        }
        file_filename = field.file_name().map(str::to_owned);
        file_bytes = Some(read_bounded_stream(field, MAX_FONT_FILE_BYTES).await?);
    }

    let bytes = file_bytes
        .ok_or_else(|| ApiError::ValidationError("Missing font file in multipart upload".into()))?;
    let filename = file_filename
        .or(text_filename)
        .ok_or_else(|| ApiError::ValidationError("Font filename is required".into()))?;
    Ok((filename, bytes))
}

async fn read_bounded_stream<E: std::fmt::Display>(
    mut stream: impl Stream<Item = Result<Bytes, E>> + Unpin,
    max_bytes: usize,
) -> ApiResult<Vec<u8>> {
    let mut out = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|error| {
            ApiError::ValidationError(format!("Cannot read font upload stream: {error}"))
        })?;
        if out.len().saturating_add(chunk.len()) > max_bytes {
            let limit_label = if max_bytes >= 1024 * 1024 {
                format!("{} MiB", max_bytes / 1024 / 1024)
            } else {
                format!("{max_bytes} bytes")
            };
            return Err(ApiError::ValidationError(format!(
                "Upload payload exceeds the {limit_label} limit"
            )));
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}
