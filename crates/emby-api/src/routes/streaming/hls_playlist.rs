use super::*;
use emby_core::hls::PlaylistOutcome;

pub(super) async fn hls_master(
    method: Method,
    State(state): State<StreamState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(mut q): Query<StreamQuery>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> Response {
    if let Err(error) = validate_and_normalize_stream_query(&mut q) {
        return ApiError::from(error).into_response();
    }
    let (_, row, permissions) = match resolve_streaming_item(
        state.catalog_access(),
        &auth,
        &id,
        q.media_source_id.as_deref(),
        MediaSourceProjection::Tracks,
    )
    .await
    {
        Ok(item) => item,
        Err(response) => return response,
    };
    let remote_cap = match resolve_streaming_remote_bitrate_cap(
        &state,
        &permissions,
        &headers,
        connect_info.as_ref().map(|Extension(info)| info),
    )
    .await
    {
        Ok(cap) => cap,
        Err(error) => return error.into_response(),
    };
    let playback = match hls_playback(&q, &auth, row.id) {
        Ok(playback) => playback,
        Err(error) => return error.into_response(),
    };
    if let Err(error) = validate_source_stream_indices(&row, &q) {
        return ApiError::from(error).into_response();
    }
    let (plan, budget) = match plan_stream_query_bitrates(
        &mut q,
        &row,
        &playback.video_codec,
        &playback.audio_codec,
        PlaybackOutput::Hls,
        remote_cap,
    ) {
        Ok(planned) => planned,
        Err(_) => return remote_bitrate_forbidden_response(),
    };
    if method != Method::HEAD && row.play_path().is_none_or(|path| path.trim().is_empty()) {
        return (StatusCode::NOT_FOUND, "Item has no file path").into_response();
    }
    let content = if method == Method::HEAD {
        Body::empty()
    } else {
        match build_hls_master_playlist(&row, &auth, &q, &plan, &budget, remote_cap) {
            Ok(manifest) => Body::from(manifest),
            Err(error) => return error.into_response(),
        }
    };
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.apple.mpegurl")
        .body(content)
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

pub(super) struct HlsPlayback {
    pub(super) session_id: String,
    pub(super) device_id: String,
    pub(super) video_codec: String,
    pub(super) audio_codec: String,
}

pub(super) fn hls_playback(
    q: &StreamQuery,
    auth: &AuthenticatedUser,
    item_id: i64,
) -> ApiResult<HlsPlayback> {
    let device_id = effective_stream_device_id(auth).to_owned();
    let video_codec = normalize_requested_video_codec(q.video_codec.as_deref(), "h264")?;
    let audio_codec = normalize_requested_audio_codec(q.audio_codec.as_deref(), "aac")?;
    let session_id = hls_session_id(q, auth, item_id, &device_id, &video_codec, &audio_codec);
    Ok(HlsPlayback {
        session_id,
        device_id,
        video_codec,
        audio_codec,
    })
}

pub(super) fn hls_session_id(
    q: &StreamQuery,
    auth: &AuthenticatedUser,
    item_id: i64,
    device_id: &str,
    video_codec: &str,
    audio_codec: &str,
) -> String {
    use std::hash::{DefaultHasher, Hash, Hasher};

    if let Some(id) = q
        .play_session_id
        .as_deref()
        .map(str::trim)
        .filter(|id| !id.is_empty())
    {
        return id.to_owned();
    }

    // Session reuse is local to this manager. Hash decoded, effective values
    // so query ordering, codec aliases and the authentication token don't
    // change the identity of a playlist refresh. Independent subtitle
    // delivery does not change the audio/video output.
    let mut key = DefaultHasher::new();
    (
        auth.user_id,
        &auth.session_id,
        device_id,
        item_id,
        q.media_source_id
            .as_deref()
            .map(str::trim)
            .unwrap_or_default(),
    )
        .hash(&mut key);
    (
        video_codec,
        audio_codec,
        q.video_stream_index,
        q.audio_stream_index,
        q.max_width,
        q.max_height,
        bitrate_kbps(q.video_bit_rate),
        bitrate_kbps(q.audio_bit_rate),
        q.audio_channels,
        q.audio_sample_rate,
        q.timing.hls_clock(),
    )
        .hash(&mut key);
    format!("implicit-{:016x}", key.finish())
}

pub(super) fn normalized_media_source_id(q: &StreamQuery) -> Option<String> {
    q.media_source_id
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

fn hls_playlist_ok_response(
    content: &str,
    auth: &AuthenticatedUser,
    media_source_id: Option<&str>,
) -> Response {
    let token = query_token(auth);
    let content = rewrite_hls_playlist_urls(content, &token, media_source_id);
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.apple.mpegurl")
        .body(Body::from(content))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

async fn hls_playlist_head_ok_response(
    playlist_path: Option<&std::path::Path>,
    auth: &AuthenticatedUser,
    media_source_id: Option<&str>,
) -> Response {
    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.apple.mpegurl")
        .header(header::CACHE_CONTROL, "no-cache");
    if let Some(path) = playlist_path
        && let Ok(content) = tokio::fs::read_to_string(path).await
        && content.contains("#EXTM3U")
        && content.contains("#EXTINF:")
    {
        let token = query_token(auth);
        let rewritten = rewrite_hls_playlist_urls(&content, &token, media_source_id);
        builder = builder.header(header::CONTENT_LENGTH, rewritten.len().to_string());
    }
    builder
        .body(Body::empty())
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn playlist_not_ready() -> Response {
    (StatusCode::SERVICE_UNAVAILABLE, "Playlist not ready yet").into_response()
}

pub(super) fn playlist_response(
    result: emby_app::AppResult<PlaylistOutcome>,
    auth: &AuthenticatedUser,
    media_source_id: Option<&str>,
) -> Response {
    match result {
        Ok(PlaylistOutcome::Ready(content)) => {
            hls_playlist_ok_response(&content, auth, media_source_id)
        }
        Ok(PlaylistOutcome::NotReady) => playlist_not_ready(),
        Ok(PlaylistOutcome::HardwareFailed) => {
            ApiError::TranscodeError("Hardware transcode failed".into()).into_response()
        }
        Ok(PlaylistOutcome::Failed(reason)) => ApiError::TranscodeError(reason).into_response(),
        Err(error) => ApiError::from(error).into_response(),
    }
}

pub(super) async fn hls_media_playlist(
    method: Method,
    State(state): State<StreamState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(mut q): Query<StreamQuery>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> Response {
    if let Err(error) = validate_and_normalize_stream_query(&mut q) {
        return ApiError::from(error).into_response();
    }
    let media_source_id = normalized_media_source_id(&q);
    let user_id_str = auth.user_id.to_string();
    let peer = connect_info.as_ref().map(|Extension(info)| info);
    let mut fallback_target: Option<HlsFallbackTarget> = None;
    if let Some(parsed_id) = parse_media_id(&id) {
        match try_prepare_reusable_hls(
            &state,
            &auth,
            &q,
            parsed_id,
            &media_source_id,
            &user_id_str,
            &headers,
            peer,
            method == Method::HEAD,
        )
        .await
        {
            Err(response) => return *response,
            Ok(None) => {}
            Ok(Some(ReusedPlaylist::Head(path))) => {
                return hls_playlist_head_ok_response(
                    Some(&path),
                    &auth,
                    q.media_source_id.as_deref(),
                )
                .await;
            }
            Ok(Some(ReusedPlaylist::Body {
                outcome,
                fallback_target: target,
            })) => match outcome {
                PlaylistOutcome::Ready(content) => {
                    return hls_playlist_ok_response(&content, &auth, q.media_source_id.as_deref());
                }
                PlaylistOutcome::NotReady => return playlist_not_ready(),
                PlaylistOutcome::Failed(reason) => {
                    return ApiError::TranscodeError(reason).into_response();
                }
                PlaylistOutcome::HardwareFailed => fallback_target = Some(target),
            },
        }
    }

    start_or_preview_hls_playlist(
        method,
        &state,
        &auth,
        &id,
        q,
        media_source_id,
        &headers,
        peer,
        fallback_target,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn start_or_preview_hls_playlist(
    method: Method,
    state: &StreamState,
    auth: &AuthenticatedUser,
    id: &str,
    mut q: StreamQuery,
    media_source_id: Option<String>,
    headers: &HeaderMap,
    peer: Option<&ConnectInfo<SocketAddr>>,
    fallback_target: Option<HlsFallbackTarget>,
) -> Response {
    let access_epoch = state
        .catalog_access()
        .authorization
        .visible_library_ids_epoch();
    let catalog_epoch = state.media_cache.media_read_cache_epoch();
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
    let (logical_path, execution_path) = match resolve_transcode_paths(state, &row).await {
        Ok(paths) => paths,
        Err(response) => return response,
    };
    let remote_cap =
        match resolve_streaming_remote_bitrate_cap(state, &permissions, headers, peer).await {
            Ok(cap) => cap,
            Err(error) => return error.into_response(),
        };

    let HlsPlayback {
        mut session_id,
        device_id,
        video_codec,
        audio_codec,
    } = match hls_playback(&q, auth, item_id) {
        Ok(playback) => playback,
        Err(error) => return error.into_response(),
    };
    let mut params = match build_transcode_params(
        state,
        &row,
        logical_path,
        execution_path,
        &q,
        video_codec.clone(),
        audio_codec.clone(),
        "hls".into(),
        Some(3),
        Some(session_id.clone()),
    )
    .await
    {
        Ok(params) => params,
        Err(error) => return ApiError::from(error).into_response(),
    };
    let plan = PlaybackPlan::new(&params, PlaybackOutput::Hls);
    if let Some(response) =
        transcode_plan_policy_denial(&permissions, state.catalog_access(), auth, &plan).await
    {
        return response;
    }
    let budget =
        match apply_remote_bitrate_budget(&mut params, &row, &q, PlaybackOutput::Hls, remote_cap) {
            Ok(budget) => budget,
            Err(_) => return remote_bitrate_forbidden_response(),
        };
    apply_hls_budget_to_session(
        &budget,
        &mut q,
        &mut params,
        &mut session_id,
        auth,
        item_id,
        &device_id,
        &video_codec,
        &audio_codec,
    );

    let target = StreamTarget {
        session_id,
        auth_session_id: auth.session_id.clone(),
        device_id,
        item_id,
        user_id: auth.user_id,
    };
    if method == Method::HEAD {
        if let Err(error) =
            state
                .execution
                .check_owner(&target.session_id, auth.user_id, &target.device_id)
        {
            return ApiError::from(emby_app::AppError::from(error)).into_response();
        }
        let existing_playlist = state.execution.preview(&target, &params);
        return hls_playlist_head_ok_response(
            existing_playlist.as_deref(),
            auth,
            q.media_source_id.as_deref(),
        )
        .await;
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
    let request_meta = emby_core::hls::HlsRequestMetadata {
        requested_item_id: parse_media_id(id).unwrap_or(item_id).to_string(),
        media_source_id,
        access_epoch,
        catalog_epoch,
    };

    let result = state
        .execution
        .playlist(target, params, request_meta, fallback_target)
        .await;
    playback_response(
        permit,
        playlist_response(
            result.map_err(Into::into),
            auth,
            q.media_source_id.as_deref(),
        ),
    )
}

#[allow(clippy::too_many_arguments)]
fn apply_hls_budget_to_session(
    budget: &BitrateBudget,
    q: &mut StreamQuery,
    params: &mut TranscodeParams,
    session_id: &mut String,
    auth: &AuthenticatedUser,
    item_id: i64,
    device_id: &str,
    video_codec: &str,
    audio_codec: &str,
) {
    if !budget.cap_enforced {
        return;
    }
    if let Some(video_kbps) = budget.encoded_video_kbps() {
        q.video_bit_rate = Some(video_kbps.saturating_mul(1_000));
    }
    if let Some(audio_kbps) = budget.encoded_audio_kbps() {
        q.audio_bit_rate = Some(audio_kbps.saturating_mul(1_000));
    }
    *session_id = hls_session_id(q, auth, item_id, device_id, video_codec, audio_codec);
    params.play_session_id = Some(session_id.clone());
}
