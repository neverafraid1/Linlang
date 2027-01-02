use super::*;
use crate::access::{parse_user_uuid, require_user_scope};
use crate::middleware::auth::EmbyDeviceHeaders;
use axum::routing::MethodRouter;
use std::sync::Arc;

use chrono::Utc;
use emby_app::playback::{PlaybackCaller, PlaybackClient, PlaybackReport, UserDataChange};

fn caller(auth: &AuthenticatedUser) -> PlaybackCaller {
    PlaybackCaller {
        user_id: auth.user_id,
        session_id: auth.session_id.clone(),
        device_id: auth.device_id.clone(),
        client_name: auth.client_name.clone(),
        is_api_key: auth.is_api_key,
    }
}
async fn extract_request_ip(
    state: &SessionRoutes,
    headers: &axum::http::HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> Option<String> {
    let peer_ip = connect_info.map(|Extension(ConnectInfo(addr))| addr.ip());
    crate::access::resolve_request_ip_string(&state.accounts, headers, peer_ip).await
}

fn extract_request_device_name(headers: &axum::http::HeaderMap) -> Option<String> {
    EmbyDeviceHeaders::playback_device_name(headers)
}

pub(super) fn playback_user_id(
    auth: &AuthenticatedUser,
    requested_user_id: Option<&str>,
) -> ApiResult<Option<Uuid>> {
    if let Some(user_id) = requested_user_id.map(parse_user_uuid).transpose()? {
        require_user_scope(auth, user_id, "update")?;
        return Ok(Some(user_id));
    }
    Ok((auth.user_id != Uuid::nil()).then_some(auth.user_id))
}

async fn playback_client(
    state: &SessionRoutes,
    headers: &HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> PlaybackClient {
    PlaybackClient {
        remote_ip: extract_request_ip(state, headers, connect_info).await,
        device_name: extract_request_device_name(headers),
    }
}
struct IncomingPlaybackReport {
    kind: PlaybackReportKind,
    query: PlaybackReportQuery,
    body: Bytes,
    legacy_path: Option<(String, String)>,
    client: PlaybackClient,
    received_at: tokio::time::Instant,
}

async fn handle_playback_report(
    state: &SessionRoutes,
    auth: &AuthenticatedUser,
    incoming: IncomingPlaybackReport,
) -> ApiResult<StatusCode> {
    let IncomingPlaybackReport {
        kind,
        query,
        body,
        legacy_path,
        client,
        received_at,
    } = incoming;
    let occurred_at = Utc::now();
    let Some(body) = parse_playback_body(body) else {
        return Ok(StatusCode::NO_CONTENT);
    };
    let legacy = legacy_path.is_some();
    let (playback_user, report) = if let Some((user, id)) = legacy_path {
        let playback_user = playback_user_id(auth, Some(&user))?;
        let item_id = parse_session_media_id(state, &id).await?;
        (
            playback_user,
            legacy_user_playback_report(body, &query, item_id),
        )
    } else {
        let playback_user = playback_user_id(auth, query.user_id.as_deref())?;
        (playback_user, merge_playback_report(body, &query))
    };
    if legacy && kind == PlaybackReportKind::Progress && report.play_session_id.is_none() {
        return Err(ApiError::PlainText {
            status: StatusCode::BAD_REQUEST,
            message: "Value cannot be null. (Parameter 'key')".into(),
        });
    }
    let item_id = report
        .item_id
        .as_deref()
        .and_then(resolve_playback_report_item_id);
    if item_id.is_none() && (report.item_id.is_some() || kind == PlaybackReportKind::Start) {
        return Ok(StatusCode::NO_CONTENT);
    }

    let before_caps = state
        .sessions
        .cached_capabilities_snapshot(&auth.session_id);
    let accepted = state
        .playback
        .clone()
        .report(
            caller(auth),
            PlaybackReport {
                kind,
                item_id,
                report,
                legacy,
                client,
                received_at,
                occurred_at,
                playback_user,
                inherit: auth.is_admin && !legacy && query.user_id.is_none(),
            },
        )
        .await?;
    if !accepted {
        return Ok(StatusCode::NO_CONTENT);
    }
    if kind == PlaybackReportKind::Stop {
        state
            .sessions
            .clear_playback_activity_throttle(&auth.session_id);
        state
            .sessions
            .clear_idle_playback_activity(&auth.session_id)
            .await?;
    } else {
        let after_caps = state
            .sessions
            .cached_capabilities_snapshot(&auth.session_id);
        let caps_changed = match (before_caps, after_caps) {
            (Some(before), Some(after)) => !Arc::ptr_eq(&before, &after),
            (None, None) => false,
            _ => true,
        };
        state
            .sessions
            .record_playback_activity(
                &auth.session_id,
                occurred_at,
                kind == PlaybackReportKind::Start || caps_changed,
            )
            .await?;
    }
    Ok(StatusCode::NO_CONTENT)
}

pub(super) fn playback_report(kind: PlaybackReportKind) -> MethodRouter<SessionRoutes> {
    post(
        move |State(state): State<SessionRoutes>,
              Extension(auth): Extension<AuthenticatedUser>,
              headers: HeaderMap,
              connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
              Query(query): Query<PlaybackReportQuery>,
              body: Bytes| async move {
            let received_at = tokio::time::Instant::now();
            let client = playback_client(&state, &headers, connect_info).await;
            handle_playback_report(
                &state,
                &auth,
                IncomingPlaybackReport {
                    kind,
                    query,
                    body,
                    legacy_path: None,
                    client,
                    received_at,
                },
            )
            .await
        },
    )
}

pub(super) async fn ping_playback(
    State(state): State<SessionRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(query): Query<PlaybackPingQuery>,
) -> ApiResult<impl IntoResponse> {
    let play_session_id = required_play_session_id(&query)?;

    state
        .sessions
        .record_playback_activity(&auth.session_id, Utc::now(), false)
        .await?;
    state
        .playback
        .ping(auth.user_id, auth.session_id, play_session_id.to_owned());
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn report_playback_stopped(
    State(state): State<SessionRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(query): Query<PlaybackReportQuery>,
    body: Bytes,
) -> ApiResult<StatusCode> {
    let received_at = tokio::time::Instant::now();
    handle_playback_report(
        &state,
        &auth,
        IncomingPlaybackReport {
            kind: PlaybackReportKind::Stop,
            query,
            body,
            legacy_path: None,
            client: PlaybackClient::default(),
            received_at,
        },
    )
    .await
}

async fn set_item_played(
    state: SessionRoutes,
    auth: AuthenticatedUser,
    user_id_str: String,
    id_str: String,
    played: bool,
) -> ApiResult<impl IntoResponse> {
    let user_id = parse_user_uuid(&user_id_str)?;
    let item_id = parse_session_media_id(&state, &id_str).await?;
    require_user_scope(&auth, user_id, "update")?;

    state
        .playback
        .clone()
        .change_user_data(
            caller(&auth),
            user_id,
            item_id,
            UserDataChange::Mark(played),
        )
        .await?;
    let data = state.playback.user_data(user_id, item_id).await?;
    Ok(Json(data))
}

pub(super) async fn mark_played(
    State(state): State<SessionRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((user_id_str, id_str)): Path<(String, String)>,
) -> ApiResult<impl IntoResponse> {
    set_item_played(state, auth, user_id_str, id_str, true).await
}

pub(super) async fn mark_unplayed(
    State(state): State<SessionRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((user_id_str, id_str)): Path<(String, String)>,
) -> ApiResult<impl IntoResponse> {
    set_item_played(state, auth, user_id_str, id_str, false).await
}

pub(super) fn legacy_playback_report(kind: PlaybackReportKind) -> MethodRouter<SessionRoutes> {
    post(
        move |State(state): State<SessionRoutes>,
              Extension(auth): Extension<AuthenticatedUser>,
              headers: HeaderMap,
              connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
              Path(path): Path<(String, String)>,
              Query(query): Query<PlaybackReportQuery>,
              body: Bytes| async move {
            let received_at = tokio::time::Instant::now();
            let client = playback_client(&state, &headers, connect_info).await;
            handle_playback_report(
                &state,
                &auth,
                IncomingPlaybackReport {
                    kind,
                    query,
                    body,
                    legacy_path: Some(path),
                    client,
                    received_at,
                },
            )
            .await
        },
    )
}

pub(super) async fn report_user_stopped(
    State(state): State<SessionRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(path): Path<(String, String)>,
    Query(query): Query<PlaybackReportQuery>,
    body: Bytes,
) -> ApiResult<StatusCode> {
    let received_at = tokio::time::Instant::now();
    handle_playback_report(
        &state,
        &auth,
        IncomingPlaybackReport {
            kind: PlaybackReportKind::Stop,
            query,
            body,
            legacy_path: Some(path),
            client: PlaybackClient::default(),
            received_at,
        },
    )
    .await
}

pub(super) async fn update_user_data(
    State(state): State<SessionRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((user_id_str, item_id_str)): Path<(String, String)>,
    Json(body): Json<Value>,
) -> ApiResult<impl IntoResponse> {
    let user_id = parse_user_uuid(&user_id_str)?;
    let item_id = parse_session_media_id(&state, &item_id_str).await?;
    require_user_scope(&auth, user_id, "update")?;
    let change = parse_user_data_change(&body)?;
    state
        .playback
        .clone()
        .change_user_data(caller(&auth), user_id, item_id, change)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(super) fn parse_user_data_change(body: &Value) -> ApiResult<UserDataChange> {
    let fields = body
        .as_object()
        .ok_or_else(|| ApiError::ValidationError("Expected a UserData object".into()))?;
    let invalid = |name: &str| ApiError::ValidationError(format!("Invalid {name}"));
    let number = |name: &str| {
        fields
            .get(name)
            .map(|value| value.as_i64().ok_or_else(|| invalid(name)))
            .transpose()
    };
    Ok(UserDataChange::Update {
        played: fields
            .get("Played")
            .map(|value| value.as_bool().ok_or_else(|| invalid("Played")))
            .transpose()?,
        position: number("PlaybackPositionTicks")?,
        play_count: number("PlayCount")?
            .map(|count| i32::try_from(count.max(0)).map_err(|_| invalid("PlayCount")))
            .transpose()?,
    })
}
