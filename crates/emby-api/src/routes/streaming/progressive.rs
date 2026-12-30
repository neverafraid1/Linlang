use super::*;

pub(super) async fn video_stream(
    method: Method,
    State(state): State<StreamState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(q): Query<StreamQuery>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> Response {
    stream_item(
        method,
        &state,
        &auth,
        &id,
        q,
        "mp4",
        "video/mp4",
        headers,
        connect_info,
        false,
    )
    .await
}

pub(super) async fn stream_container(
    method: Method,
    State(state): State<StreamState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((id, container)): Path<(String, String)>,
    Query(q): Query<StreamQuery>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> Response {
    let content_type = container_to_mime(&container);
    stream_item(
        method,
        &state,
        &auth,
        &id,
        q,
        &container,
        content_type,
        headers,
        connect_info,
        true,
    )
    .await
}

fn is_original_stream_file(stream_file_name: &str) -> bool {
    stream_file_name
        .split_once('.')
        .is_some_and(|(stem, _)| stem.eq_ignore_ascii_case("original"))
}

fn is_direct_stream_request(q: &StreamQuery) -> bool {
    q.static_param.unwrap_or(false)
}

pub(super) async fn video_stream_file(
    method: Method,
    state: State<StreamState>,
    auth: Extension<AuthenticatedUser>,
    Path((id, stream_file_name)): Path<(String, String)>,
    Query(mut q): Query<StreamQuery>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> Response {
    let container = infer_stream_container(&stream_file_name, q.container.as_deref());
    if is_original_stream_file(&stream_file_name) {
        q.static_param = Some(true);
    }
    stream_container(
        method,
        state,
        auth,
        Path((id, container)),
        Query(q),
        headers,
        connect_info,
    )
    .await
}

pub(super) async fn audio_stream(
    method: Method,
    State(state): State<StreamState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(q): Query<StreamQuery>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> Response {
    stream_item(
        method,
        &state,
        &auth,
        &id,
        q,
        "mp3",
        "audio/mpeg",
        headers,
        connect_info,
        false,
    )
    .await
}

async fn direct_stream_head(
    state: &StreamState,
    row: &emby_app::delivery::DeliverySource,
    path: &str,
    content_type: &str,
) -> Response {
    let metadata_len = if row.remote() {
        None
    } else {
        match state.delivery.open_local_media(row, path).await {
            Ok(verified) => Some(verified.metadata.len()),
            Err(error) => return ApiError::from(error).into_response(),
        }
    };
    // GET serves the current local file, even while the scanner still has
    // yesterday's size. Remote wrappers may only have a positive probed size.
    let content_length = metadata_len.or_else(|| {
        row.size
            .and_then(|size| u64::try_from(size).ok())
            .filter(|size| *size > 0)
    });

    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::ACCEPT_RANGES, "bytes");
    if let Some(len) = content_length {
        builder = builder.header(header::CONTENT_LENGTH, len.to_string());
    }
    builder
        .body(Body::empty())
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn head_content_type_for_item(
    row: &emby_app::delivery::DeliverySource,
    play_path: &str,
    fallback: &str,
) -> String {
    if let Some(container) = row
        .container
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty() && !value.eq_ignore_ascii_case("strm"))
    {
        let mime = container_to_mime(container);
        if mime != "application/octet-stream" {
            return mime.to_string();
        }
    }

    let clean_path = play_path.split(['?', '#']).next().unwrap_or(play_path);
    if let Some(extension) = std::path::Path::new(clean_path)
        .extension()
        .and_then(|value| value.to_str())
    {
        let mime = container_to_mime(extension);
        if mime != "application/octet-stream" {
            return mime.to_string();
        }
    }

    fallback.to_string()
}

fn direct_stream_content_type(
    row: &emby_app::delivery::DeliverySource,
    play_path: &str,
    requested_content_type: &str,
    explicit_container: bool,
) -> String {
    if explicit_container {
        requested_content_type.to_string()
    } else {
        head_content_type_for_item(row, play_path, requested_content_type)
    }
}

#[allow(clippy::too_many_arguments)]
async fn stream_item(
    method: Method,
    state: &StreamState,
    auth: &AuthenticatedUser,
    id: &str,
    q: StreamQuery,
    container: &str,
    content_type: &str,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    explicit_container: bool,
) -> Response {
    if is_direct_stream_request(&q) {
        serve_direct_stream(
            method,
            state,
            auth,
            id,
            q,
            content_type,
            headers,
            connect_info,
            explicit_container,
        )
        .await
    } else {
        serve_transcoded_stream(
            method,
            state,
            auth,
            id,
            q,
            container,
            content_type,
            headers,
            connect_info,
        )
        .await
    }
}

#[allow(clippy::too_many_arguments)]
async fn serve_direct_stream(
    method: Method,
    state: &StreamState,
    auth: &AuthenticatedUser,
    id: &str,
    q: StreamQuery,
    content_type: &str,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    explicit_container: bool,
) -> Response {
    let (item_id, row, permissions) = match resolve_streaming_item(
        state.catalog_access(),
        auth,
        id,
        q.media_source_id.as_deref(),
        MediaSourceProjection::File,
    )
    .await
    {
        Ok(item) => item,
        Err(response) => return response,
    };
    let path = match row.play_path().map(str::to_owned) {
        Some(p) => p,
        None => return (StatusCode::NOT_FOUND, "Item has no file path").into_response(),
    };
    let remote_cap = match resolve_streaming_remote_bitrate_cap(
        state,
        &permissions,
        &headers,
        connect_info.as_ref().map(|Extension(info)| info),
    )
    .await
    {
        Ok(cap) => cap,
        Err(error) => return error.into_response(),
    };
    if let Some(cap) = remote_cap {
        let bitrate = match source_bitrate_bps(&row) {
            Some(br) => Some(br),
            None => match resolve_streaming_item(
                state.catalog_access(),
                auth,
                id,
                q.media_source_id.as_deref(),
                MediaSourceProjection::Tracks,
            )
            .await
            {
                Ok((_, tracks_row, _)) => source_bitrate_bps(&tracks_row),
                Err(response) => return response,
            },
        };
        if bitrate.is_some_and(|br| br > cap) {
            return remote_bitrate_forbidden_response();
        }
    }

    let direct_content_type =
        direct_stream_content_type(&row, &path, content_type, explicit_container);
    if method == Method::HEAD {
        return direct_stream_head(state, &row, &path, &direct_content_type).await;
    }
    let permit = match state.delivery.reserve_stream(
        auth,
        &permissions,
        item_id,
        q.play_session_id.as_deref(),
    ) {
        Ok(permit) => permit,
        Err(error) => return ApiError::from(error).into_response(),
    };
    if let Some(response) = try_direct_link_redirect(
        &state.delivery,
        auth,
        &row,
        &path,
        DirectLinkRequest {
            request_type: DirectLinkRequestType::Stream,
            headers: &headers,
            connect_info,
            play_session_id: q.play_session_id.as_deref(),
        },
    )
    .await
    {
        return playback_response(permit, response);
    }
    let response = if row.remote() {
        crate::media_io::relay_remote_media(
            &state.delivery,
            &path,
            &direct_content_type,
            headers,
            None,
            false,
        )
        .await
    } else {
        match state.delivery.open_local_media(&row, &path).await {
            Ok(verified) => crate::media_io::serve_verified_local_media(
                verified,
                &direct_content_type,
                headers,
                None,
            )
            .await
            .unwrap_or_else(|(op, error)| {
                if op == "seek" {
                    tracing::warn!(path = %path, %error, "Media file seek failed");
                    StatusCode::INTERNAL_SERVER_ERROR.into_response()
                } else {
                    media_io_error_response(&path, op, error)
                }
            }),
            Err(error) => ApiError::from(error).into_response(),
        }
    };
    playback_response(permit, response)
}

#[allow(clippy::too_many_arguments)]
async fn serve_transcoded_stream(
    method: Method,
    state: &StreamState,
    auth: &AuthenticatedUser,
    id: &str,
    mut q: StreamQuery,
    container: &str,
    content_type: &str,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> Response {
    let container = match validate_progressive_container(container) {
        Ok(container) => container,
        Err(error) => return error.into_response(),
    };
    if let Err(error) = validate_and_normalize_stream_query(&mut q) {
        return ApiError::from(error).into_response();
    }
    let video_codec = match normalize_requested_video_codec(q.video_codec.as_deref(), "copy") {
        Ok(codec) => codec,
        Err(error) => return error.into_response(),
    };
    let audio_codec = match normalize_requested_audio_codec(q.audio_codec.as_deref(), "copy") {
        Ok(codec) => codec,
        Err(error) => return error.into_response(),
    };

    let (item_id, row, permissions) = match resolve_streaming_item(
        state.catalog_access(),
        auth,
        id,
        q.media_source_id.as_deref(),
        MediaSourceProjection::Tracks,
    )
    .await
    {
        Ok(item) => item,
        Err(response) => return response,
    };
    let path = match row.play_path().map(str::to_owned) {
        Some(p) => p,
        None => return (StatusCode::NOT_FOUND, "Item has no file path").into_response(),
    };
    if let Err(error) = validate_transcode_source_path(&row, &path) {
        return ApiError::from(error).into_response();
    }
    let path = if row.remote() {
        path
    } else {
        match state.delivery.authorize_local_media_path(&row, &path).await {
            Ok(verified) => verified.to_string_lossy().into_owned(),
            Err(error) => return ApiError::from(error).into_response(),
        }
    };
    let remote_cap = match resolve_streaming_remote_bitrate_cap(
        state,
        &permissions,
        &headers,
        connect_info.as_ref().map(|Extension(info)| info),
    )
    .await
    {
        Ok(cap) => cap,
        Err(error) => return error.into_response(),
    };
    clamp_query_bitrates(&mut q, remote_cap);

    let params = match build_transcode_params(
        state,
        &row,
        path,
        &q,
        video_codec,
        audio_codec,
        container,
        None,
        None,
    )
    .await
    {
        Ok(params) => params,
        Err(error) => return ApiError::from(error).into_response(),
    };
    let plan = PlaybackPlan::new(&params, PlaybackOutput::Progressive);
    if let Some(response) =
        transcode_plan_policy_denial(&permissions, state.catalog_access(), auth, &plan).await
    {
        return response;
    }
    if exceeds_remote_copy_bitrate(&row, &plan, remote_cap) {
        return remote_bitrate_forbidden_response();
    }

    let session = q
        .play_session_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let device = effective_stream_device_id(auth, q.device_id.as_deref());
    if method == Method::HEAD {
        if let Some(id) = session
            && let Err(error) = state.execution.check_owner(id, auth.user_id, device)
        {
            return ApiError::from(emby_app::AppError::from(error)).into_response();
        }
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, content_type)
            .body(Body::empty())
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
    }
    let permit = match state.delivery.reserve_stream(
        auth,
        &permissions,
        item_id,
        q.play_session_id.as_deref(),
    ) {
        Ok(permit) => permit,
        Err(error) => return ApiError::from(error).into_response(),
    };
    let session_id = session
        .map(str::to_owned)
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let target = StreamTarget {
        session_id,
        device_id: device.to_owned(),
        item_id,
        user_id: auth.user_id,
    };
    let response = match state.execution.progressive(target, params).await {
        Ok(stream) => Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, content_type)
            .header(header::TRANSFER_ENCODING, "chunked")
            .body(Body::from_stream(stream))
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response()),
        Err(error) => ApiError::from(emby_app::AppError::from(error)).into_response(),
    };
    playback_response(permit, response)
}

fn media_io_error_response(path: &str, op: &'static str, error: std::io::Error) -> Response {
    crate::media_io::file_io_error_response(
        path,
        "media",
        op,
        || (StatusCode::NOT_FOUND, "File not found").into_response(),
        error,
    )
}

/// 支持 Range 请求的文件服务（断点续传）
pub(crate) async fn serve_file_with_range(
    path: &str,
    content_type: &str,
    headers: HeaderMap,
) -> Response {
    crate::media_io::serve_local_media(path, content_type, headers, None)
        .await
        .unwrap_or_else(|(op, error)| {
            if op == "seek" {
                tracing::warn!(path, %error, "Media file seek failed");
                StatusCode::INTERNAL_SERVER_ERROR.into_response()
            } else {
                media_io_error_response(path, op, error)
            }
        })
}
