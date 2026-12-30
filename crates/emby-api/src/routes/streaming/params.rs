use super::*;

pub(super) fn infer_stream_container(
    stream_file_name: &str,
    query_container: Option<&str>,
) -> String {
    query_container
        .filter(|v| !v.trim().is_empty())
        .or_else(|| {
            std::path::Path::new(stream_file_name)
                .extension()
                .and_then(|v| v.to_str())
        })
        .unwrap_or("mp4")
        .trim_start_matches('.')
        .to_ascii_lowercase()
}

/// Use the authenticated session's `device_id` as authoritative whenever
/// present (`!= "unknown"`). Only fall back to `?DeviceId=` for sessionless
/// API-key requests (`auth.device_id == "unknown"`).
pub(super) fn effective_stream_device_id<'a>(
    auth: &'a AuthenticatedUser,
    requested: Option<&'a str>,
) -> &'a str {
    if !auth.device_id.is_empty() && auth.device_id != "unknown" {
        return &auth.device_id;
    }
    requested
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .unwrap_or(&auth.device_id)
}

pub(super) fn normalize_requested_video_codec(
    raw: Option<&str>,
    default: &str,
) -> ApiResult<String> {
    resolve_allowed_video_codec(raw, default).map_err(ApiError::from)
}

pub(super) fn normalize_requested_audio_codec(
    raw: Option<&str>,
    default: &str,
) -> ApiResult<String> {
    resolve_allowed_audio_codec(raw, default).map_err(ApiError::from)
}

pub(super) fn validate_progressive_container(container: &str) -> ApiResult<String> {
    resolve_allowed_progressive_container(container).map_err(ApiError::from)
}

pub(super) async fn resolve_streaming_remote_bitrate_cap(
    state: &StreamState,
    permissions: &MediaPermissions,
    headers: &HeaderMap,
    connect_info: Option<&ConnectInfo<SocketAddr>>,
) -> ApiResult<Option<u64>> {
    let user_limit = permissions.remote_client_bitrate_limit();
    let global_limit = state.execution.global_remote_bitrate_limit().await;
    if user_limit == 0 && global_limit == 0 {
        return Ok(None);
    }
    let peer_ip = connect_info.map(|ConnectInfo(addr)| addr.ip());
    let (_, is_lan) =
        crate::access::resolve_client_network_checked(&state.delivery.accounts, headers, peer_ip)
            .await?;
    Ok(emby_app::playback_info::effective_remote_bitrate_cap(
        !is_lan,
        user_limit,
        global_limit,
    ))
}

pub(super) fn remote_bitrate_forbidden_response() -> Response {
    ApiError::Forbidden("Media bitrate exceeds remote client bitrate limit".into()).into_response()
}

async fn has_reusable_hls_candidate(
    state: &StreamState,
    q: &StreamQuery,
    candidate_session_id: &str,
) -> bool {
    if state.execution.has_hls_session(candidate_session_id) {
        return true;
    }
    let implicit_session = q
        .play_session_id
        .as_deref()
        .is_none_or(|id| id.trim().is_empty());
    implicit_session && state.execution.global_remote_bitrate_limit().await > 0
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn try_prepare_reusable_hls(
    state: &StreamState,
    auth: &AuthenticatedUser,
    q: &mut StreamQuery,
    parsed_id: i64,
    media_source_id: &Option<String>,
    user_id_str: &str,
    headers: &HeaderMap,
    connect_info: Option<&ConnectInfo<SocketAddr>>,
    head: bool,
) -> Result<Option<ReusedPlaylist>, Box<Response>> {
    let initial = hls_playback(q, auth, parsed_id).map_err(|err| Box::new(err.into_response()))?;
    if !has_reusable_hls_candidate(state, q, &initial.session_id).await {
        return Ok(None);
    }
    let request_meta = emby_core::hls::HlsRequestMetadata {
        requested_item_id: parsed_id.to_string(),
        media_source_id: media_source_id.clone(),
        access_epoch: state
            .catalog_access()
            .authorization
            .visible_library_ids_epoch(),
        catalog_epoch: state.media_cache.media_read_cache_epoch(),
    };
    let permissions = MediaPermissions::load(state.catalog_access(), auth.user_id)
        .await
        .map_err(|err| {
            Box::new(crate::ApiError::from(emby_app::AppError::from(err)).into_response())
        })?;
    if let Some(response) = media_playback_denial(state.catalog_access(), auth, &permissions).await
    {
        return Err(Box::new(response));
    }
    let remote_cap =
        resolve_streaming_remote_bitrate_cap(state, &permissions, headers, connect_info)
            .await
            .map_err(|err| Box::new(err.into_response()))?;
    clamp_query_bitrates(q, remote_cap);
    let candidate = if remote_cap.is_some() {
        hls_playback(q, auth, parsed_id).map_err(|err| Box::new(err.into_response()))?
    } else {
        initial
    };
    if !state.execution.has_hls_session(&candidate.session_id) {
        return Ok(None);
    }
    let Some(reusable) = state
        .match_reusable_hls(
            q,
            candidate.video_codec,
            candidate.audio_codec,
            candidate.session_id,
            candidate.device_id,
            user_id_str,
            request_meta,
        )
        .await
        .map_err(|e| Box::new(ApiError::from(e).into_response()))?
    else {
        return Ok(None);
    };
    if remote_cap.is_some() && reusable.plan().copies_primary_track() {
        return Ok(None);
    }
    if let Some(response) =
        transcode_plan_policy_denial(&permissions, state.catalog_access(), auth, reusable.plan())
            .await
    {
        return Err(Box::new(response));
    }
    if head {
        return Ok(Some(ReusedPlaylist::Head(reusable.head_path())));
    }
    let (outcome, fallback_target) = reusable.resolve_body().await;
    if matches!(outcome, emby_core::hls::PlaylistOutcome::Ready(_))
        && let Some(mut permit) = state
            .delivery
            .reserve_stream(auth, &permissions, parsed_id, q.play_session_id.as_deref())
            .map_err(|e| Box::new(ApiError::from(e).into_response()))?
        && !permit.deliver()
    {
        return Err(Box::new(StatusCode::GONE.into_response()));
    }
    Ok(Some(ReusedPlaylist::Body {
        outcome,
        fallback_target,
    }))
}
