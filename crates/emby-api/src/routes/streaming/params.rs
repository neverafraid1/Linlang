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

/// Derive transcode ownership strictly from the authenticated caller (never
/// from untrusted query `?DeviceId=`), keeping start, reuse, stop, reporting,
/// and non-admin cancellation consistent for both normal sessions and
/// device-less API keys.
pub(super) fn effective_stream_device_id(auth: &AuthenticatedUser) -> &str {
    auth.stream_owner_device_id()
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
    crate::access::resolve_remote_bitrate_cap(
        &state.delivery.accounts,
        permissions,
        headers,
        connect_info,
    )
    .await
}

pub(super) fn remote_bitrate_forbidden_response() -> Response {
    ApiError::Forbidden("Media bitrate exceeds remote client bitrate limit".into()).into_response()
}

pub(super) async fn resolve_transcode_paths(
    state: &StreamState,
    row: &emby_app::delivery::DeliverySource,
) -> Result<(String, String), Response> {
    let Some(logical_path) = row.play_path().map(str::to_owned) else {
        return Err((StatusCode::NOT_FOUND, "Item has no file path").into_response());
    };
    if let Err(error) = validate_transcode_source_path(row, &logical_path) {
        return Err(ApiError::from(error).into_response());
    }
    let execution_path = if row.remote() {
        logical_path.clone()
    } else {
        match state
            .delivery
            .authorize_local_media_path(row, &logical_path)
            .await
        {
            Ok(verified) => verified.to_string_lossy().into_owned(),
            Err(error) => return Err(ApiError::from(error).into_response()),
        }
    };
    Ok((logical_path, execution_path))
}

pub(super) struct TranscodeSource {
    pub(super) row: emby_app::delivery::DeliverySource,
    permissions: MediaPermissions,
    logical_path: String,
    execution_path: String,
    remote_cap: Option<u64>,
}

pub(super) struct PreparedTranscode {
    pub(super) params: TranscodeParams,
    pub(super) budget: BitrateBudget,
    permissions: MediaPermissions,
    item_id: i64,
}

pub(super) async fn prepare_transcode_source(
    state: &StreamState,
    auth: &AuthenticatedUser,
    id: &str,
    q: &StreamQuery,
    headers: &HeaderMap,
    peer: Option<&ConnectInfo<SocketAddr>>,
) -> Result<TranscodeSource, Box<Response>> {
    let (_, row, permissions) = resolve_streaming_item(
        state.catalog_access(),
        auth,
        id,
        q.media_source_id.as_deref(),
        MediaSourceProjection::Tracks,
    )
    .await
    .map_err(Box::new)?;
    let (logical_path, execution_path) = resolve_transcode_paths(state, &row)
        .await
        .map_err(Box::new)?;
    let remote_cap = resolve_streaming_remote_bitrate_cap(state, &permissions, headers, peer)
        .await
        .map_err(|error| Box::new(error.into_response()))?;
    Ok(TranscodeSource {
        row,
        permissions,
        logical_path,
        execution_path,
        remote_cap,
    })
}

impl TranscodeSource {
    pub(super) async fn prepare(
        self,
        state: &StreamState,
        auth: &AuthenticatedUser,
        q: &StreamQuery,
        codecs: (String, String),
        container: String,
        hls_session: Option<String>,
    ) -> Result<PreparedTranscode, Box<Response>> {
        let output = if hls_session.is_some() {
            PlaybackOutput::Hls
        } else {
            PlaybackOutput::Progressive
        };
        let mut params = build_transcode_params(
            state,
            &self.row,
            self.logical_path,
            self.execution_path,
            q,
            codecs.0,
            codecs.1,
            container,
            hls_session.as_ref().map(|_| 3),
            hls_session,
        )
        .await
        .map_err(|error| Box::new(ApiError::from(error).into_response()))?;
        let plan = PlaybackPlan::new(&params, output);
        if let Some(response) =
            transcode_plan_policy_denial(&self.permissions, state.catalog_access(), auth, &plan)
                .await
        {
            return Err(Box::new(response));
        }
        let budget =
            apply_remote_bitrate_budget(&mut params, &self.row, q, output, self.remote_cap)
                .map_err(|_| Box::new(remote_bitrate_forbidden_response()))?;
        Ok(PreparedTranscode {
            params,
            budget,
            permissions: self.permissions,
            item_id: self.row.id,
        })
    }
}

impl PreparedTranscode {
    pub(super) fn reserve(
        &self,
        state: &StreamState,
        auth: &AuthenticatedUser,
        q: &StreamQuery,
    ) -> ApiResult<Option<emby_app::streaming::StreamPermit>> {
        state
            .delivery
            .reserve_stream(
                auth,
                &self.permissions,
                self.item_id,
                q.play_session_id.as_deref(),
            )
            .map_err(ApiError::from)
    }
}

pub(super) type AuthenticatedCaller = (
    Extension<AuthenticatedUser>,
    Option<Extension<emby_app::authentication::RequestAuthEpoch>>,
);

pub(super) async fn revalidate_stream_auth_epoch(
    state: &StreamState,
    auth: &AuthenticatedUser,
    auth_epoch: Option<Extension<emby_app::authentication::RequestAuthEpoch>>,
) -> Result<(), Response> {
    if let Some(Extension(emby_app::authentication::RequestAuthEpoch(ep))) = auth_epoch
        && ep != state.delivery.auth_cache_epoch()
        && let Err(error) = state.delivery.accounts.revalidate_active_auth(auth).await
    {
        return Err(ApiError::from(error).into_response());
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn try_prepare_reusable_hls(
    state: &StreamState,
    auth: &AuthenticatedUser,
    auth_epoch: Option<Extension<emby_app::authentication::RequestAuthEpoch>>,
    q: &StreamQuery,
    parsed_id: i64,
    media_source_id: &Option<String>,
    user_id_str: &str,
    headers: &HeaderMap,
    connect_info: Option<&ConnectInfo<SocketAddr>>,
    head: bool,
) -> Result<Option<ReusedPlaylist>, Box<Response>> {
    let candidate =
        hls_playback(q, auth, parsed_id).map_err(|err| Box::new(err.into_response()))?;
    if !state.execution.has_hls_session(&candidate.session_id) {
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
    // When a remote bitrate cap is active, fall through to the slow path so
    // `apply_remote_bitrate_budget` validates exact source track bitrates and
    // enforces `enforce_video_bitrate_ceiling` before reusing the session.
    if remote_cap.is_some() {
        return Ok(None);
    }
    let session_id = candidate.session_id.clone();
    let device_id = candidate.device_id.clone();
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
    if let Some(response) =
        transcode_plan_policy_denial(&permissions, state.catalog_access(), auth, reusable.plan())
            .await
    {
        return Err(Box::new(response));
    }
    if head {
        return Ok(Some(ReusedPlaylist::Head(reusable.head_path())));
    }
    let version_id = reusable.version_id();
    let (outcome, fallback_target) = reusable.resolve_body().await;
    if matches!(outcome, emby_core::hls::PlaylistOutcome::Ready(_)) {
        let mut permit = state
            .delivery
            .reserve_stream(auth, &permissions, version_id, q.play_session_id.as_deref())
            .map_err(|e| Box::new(ApiError::from(e).into_response()))?;
        if let Err(response) = revalidate_stream_auth_epoch(state, auth, auth_epoch).await {
            drop(permit);
            state
                .execution
                .retire_hls_output(&session_id, auth.user_id, &device_id)
                .await;
            return Err(Box::new(response));
        }
        if let Some(permit) = permit.as_mut()
            && !permit.deliver()
        {
            return Err(Box::new(StatusCode::GONE.into_response()));
        }
    }
    Ok(Some(ReusedPlaylist::Body {
        outcome,
        fallback_target,
    }))
}
