use super::*;
use crate::access::{parse_user_uuid, require_user_scope};
use axum::routing::MethodRouter;
use chrono::{DateTime, Utc};
use emby_app::playback_reporting::PlaybackReportingEvent;
use emby_playback::{
    HeartbeatPositions, PauseTransition, PlaybackChange, PlaybackEvent, PlaybackRuntimeSnapshot,
    PlaybackTarget, ReportedHeartbeat,
};

fn compute_heartbeat_deltas(
    last_paused: &mut Option<bool>,
    last_play_method: &mut Option<String>,
    current_paused: Option<bool>,
    current_play_method: Option<String>,
) -> (Option<bool>, Option<String>) {
    let delta_paused = match current_paused {
        Some(paused) if *last_paused != Some(paused) => {
            *last_paused = Some(paused);
            Some(paused)
        }
        _ => None,
    };
    let delta_method = match current_play_method {
        Some(method) if last_play_method.as_deref() != Some(method.as_str()) => {
            *last_play_method = Some(method.clone());
            Some(method)
        }
        _ => None,
    };
    (delta_paused, delta_method)
}

fn next_progress_heartbeat_deltas(
    runtime: &mut PlaybackRuntimeSnapshot,
    report: &PlaybackProgressInfo,
    method: Option<String>,
) -> (Option<bool>, Option<String>) {
    let paused = effective_is_paused(report);
    if let Some(last) = &mut runtime.reported_heartbeat
        && last.item_id == runtime.resolved_item_id
        && last.play_session_id == report.play_session_id
    {
        return compute_heartbeat_deltas(&mut last.paused, &mut last.method, paused, method);
    }
    runtime.reported_heartbeat = Some(ReportedHeartbeat {
        item_id: runtime.resolved_item_id,
        play_session_id: report.play_session_id.clone(),
        paused: Some(paused.unwrap_or(false)),
        method: method.clone(),
    });
    (paused, method)
}

async fn extract_request_ip(
    state: &ApiState,
    headers: &axum::http::HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> Option<String> {
    let peer_ip = connect_info.map(|Extension(ConnectInfo(addr))| addr.ip());
    crate::access::resolve_request_ip_string(state, headers, peer_ip).await
}

fn extract_request_device_name(headers: &axum::http::HeaderMap) -> Option<String> {
    headers
        .get("X-Emby-Device-Name")
        .or_else(|| headers.get("X-MediaBrowser-Device-Name"))
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .or_else(|| crate::middleware::auth::parse_emby_auth_headers(headers).device)
}

fn resolve_reporting_play_method(
    state: &ApiState,
    reported: Option<&emby_dto::enums::PlayMethod>,
    play_session_id: Option<&str>,
    device_id: &str,
    item_id: Option<i64>,
) -> Option<String> {
    if let Some(method) = reported {
        let label = match method {
            emby_dto::enums::PlayMethod::DirectPlay => "DirectPlay",
            emby_dto::enums::PlayMethod::DirectStream => "DirectStream",
            emby_dto::enums::PlayMethod::Transcode => "Transcode",
        };
        return Some(label.to_string());
    }
    let item_str = item_id.map(|id| id.to_string());
    state
        .transcode_manager
        .active_play_method(play_session_id, device_id, item_str.as_deref())
        .map(ToString::to_string)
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

async fn resolve_playback_media_item(
    state: &ApiState,
    playback_user: Option<Uuid>,
    item_id: i64,
    media_source_id: Option<&str>,
) -> ApiResult<Option<emby_db::models::MediaItemRow>> {
    let item = if let Some(user_id) = playback_user {
        require_item_access(state.catalog_access(), user_id, item_id).await?
    } else {
        match emby_db::repo::items::get_by_id(&state.db, item_id).await? {
            Some(item) => item,
            None => return Ok(None),
        }
    };
    let Some(ms_id) = media_source_id
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return Ok(Some(item));
    };
    // Resolve the exact physical version when MediaSourceId matches a sibling
    // version of this entity in the same library (either `mediasource_<id>` /
    // `media_sources[*].Id` or a direct decimal version ID). Fall back to the
    // authorized item rather than rejecting playback reports from clients that
    // send opaque or stale MediaSourceId values.
    if let Some(source_item) =
        emby_db::repo::items::get_by_entity_media_source_id(&state.db, item.entity_id, ms_id)
            .await?
        && source_item.library_id == item.library_id
    {
        return Ok(Some(source_item));
    }
    let alt_version = if let Some(alt_id) = parse_media_id(ms_id) {
        emby_db::repo::items::get_by_id(&state.db, alt_id).await?
    } else {
        None
    };
    if let Some(source_item) = alt_version
        && source_item.entity_id == item.entity_id
        && source_item.library_id == item.library_id
    {
        return Ok(Some(source_item));
    }
    Ok(Some(item))
}

#[derive(Default)]
struct PlaybackClient {
    remote_ip: Option<String>,
    device_name: Option<String>,
}

impl PlaybackClient {
    async fn from_request(
        state: &ApiState,
        headers: &HeaderMap,
        connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    ) -> Self {
        Self {
            remote_ip: extract_request_ip(state, headers, connect_info).await,
            device_name: extract_request_device_name(headers),
        }
    }
}

/// Only a new Start may reassign an active instance. An administrator can
/// omit the delegated user on continuations, including an empty Stop.
fn bind_playback_user(
    target: &mut PlaybackTarget,
    kind: PlaybackReportKind,
    user: Option<Uuid>,
    inherit: bool,
) -> ApiResult<Option<Uuid>> {
    if kind == PlaybackReportKind::Start {
        target.cached = target
            .cached
            .take()
            .filter(|active| active.playback_user() == user && !active.clock.completed());
        return Ok(user);
    }
    match &target.cached {
        None => Ok(user),
        Some(active) if inherit || active.playback_user() == user => Ok(active.playback_user()),
        Some(_) => Err(ApiError::NotFound("Playback session not found".into())),
    }
}

/// Refreshing the physical version never resets instance-level state such
/// as completion delivery or the last resume point.
async fn resolve_runtime(
    state: &ApiState,
    user_id: Option<Uuid>,
    target: PlaybackTarget,
    report: &PlaybackProgressInfo,
    reauthorize: bool,
) -> ApiResult<PlaybackRuntimeSnapshot> {
    let PlaybackTarget { item_id, cached } = target;
    let source = report
        .media_source_id
        .as_deref()
        .filter(|s| !s.trim().is_empty());
    let reuse = cached.as_ref().is_some_and(|snapshot| {
        source.is_none_or(|id| snapshot.media_source_id.as_deref() == Some(id))
    });
    let mut runtime = cached.unwrap_or_else(|| PlaybackRuntimeSnapshot {
        user_id: user_id.unwrap_or_default(),
        ..Default::default()
    });
    if !reuse {
        let item = resolve_playback_media_item(state, user_id, item_id, source).await?;
        runtime.item_id = item_id;
        runtime.resolved_item_id = item.as_ref().map_or(item_id, |row| row.id);
        runtime.series_id = item.as_ref().and_then(|row| row.series_id);
        runtime.run_time_ticks = item.as_ref().and_then(|row| row.run_time_ticks);
        runtime.library_id = item.as_ref().map(|row| row.library_id);
        runtime.item_path = item
            .as_ref()
            .and_then(|row| row.play_path())
            .and_then(emby_app::clouddrive::local_media_path)
            .map(str::to_owned);
        runtime.media_source_id = source.map(str::to_owned);
        runtime.last_audio_stream_index = None;
        runtime.last_subtitle_stream_index = None;
    } else if reauthorize && let Some(user_id) = user_id {
        require_item_access(state.catalog_access(), user_id, item_id).await?;
    }
    runtime.play_session_id = runtime
        .play_session_id
        .or_else(|| report.play_session_id.clone());
    Ok(runtime)
}

/// Keep the synchronous position and the admission of deferred writes under
/// the same lifecycle guard. A failed replacement leaves the old write valid.
async fn replace_now_playing(
    state: &ApiState,
    session_id: &str,
    item_id: i64,
    position: Option<i64>,
) -> ApiResult<()> {
    emby_db::repo::sessions::update_now_playing(&state.db, session_id, Some(item_id), position)
        .await?;
    state.playback.supersede_progress(session_id);
    Ok(())
}

async fn apply_playback_started(
    state: &ApiState,
    auth: &AuthenticatedUser,
    mut runtime: PlaybackRuntimeSnapshot,
    report: &PlaybackProgressInfo,
    client: PlaybackClient,
    occurred_at: DateTime<Utc>,
) -> ApiResult<()> {
    let playback_user = runtime.playback_user();
    let item_id = runtime.item_id;
    let position_ticks = report.position_ticks;
    replace_now_playing(state, &auth.session_id, item_id, position_ticks).await?;
    if let Some(user_id) = playback_user {
        emby_db::repo::playstate::record_playback_started(&state.db, user_id, item_id, occurred_at)
            .await?;
        state
            .media_cache
            .invalidate_user_media_read_cache(user_id)
            .await;
        state
            .activity_log()
            .record_playback_event(
                &auth.session_id,
                auth.client_name.as_deref(),
                user_id,
                item_id,
                true,
            )
            .await?;
    }
    let resolved_item_id = runtime.resolved_item_id;
    let item_runtime = runtime.run_time_ticks;
    let item_library_id = runtime.library_id;
    let item_path = runtime.item_path.clone();
    let play_method = resolve_reporting_play_method(
        state,
        report.play_method.as_ref(),
        report.play_session_id.as_deref(),
        &auth.device_id,
        Some(resolved_item_id),
    );
    if let Some(user_id) = playback_user {
        maybe_remember_track_selections(state, user_id, &mut runtime, report).await;
    }
    let reported_paused = effective_is_paused(report);
    runtime.clock.start(
        position_ticks,
        reported_paused.unwrap_or(false),
        occurred_at,
    );
    runtime.reported_heartbeat = playback_user.map(|_| ReportedHeartbeat {
        item_id: resolved_item_id,
        play_session_id: report.play_session_id.clone(),
        paused: Some(reported_paused.unwrap_or(false)),
        method: play_method.clone(),
    });
    state.playback.activate(&auth.session_id, runtime);
    update_playback_runtime_state(state, &auth.session_id, report, true).await?;
    state.invalidate_active_sessions_snapshot();
    trigger_clouddrive_prefetch_start(
        state,
        &auth.session_id,
        report.play_session_id.clone(),
        item_path,
    );
    state
        .inner
        .emit_webhook(emby_core::webhook::WebhookEvent::Playback {
            kind: emby_core::webhook::PlaybackWebhookKind::Start,
            user_id: playback_user,
            item_id: resolved_item_id,
            library_id: item_library_id,
            session_id: auth.session_id.clone(),
            device_id: auth.device_id.clone(),
            position_ticks,
            played_to_completion: false,
            play_session_id: report.play_session_id.clone(),
            media_source_id: report.media_source_id.clone(),
        });
    if let Some(user_id) = playback_user {
        state.inner.observe_playback(PlaybackEvent {
            session_id: &auth.session_id,
            play_session_id: report.play_session_id.as_deref(),
            user_id,
            item_id: resolved_item_id,
            library_id: item_library_id,
            run_time_ticks: item_runtime,
            occurred_at,
            change: PlaybackChange::Started {
                position: position_ticks,
                paused: reported_paused.unwrap_or(false),
            },
        });
        state
            .inner
            .emit_playback_reporting(PlaybackReportingEvent::Start {
                session_id: auth.session_id.clone(),
                user_id,
                logical_item_id: item_id,
                item_id: resolved_item_id,
                play_session_id: report.play_session_id.clone(),
                play_method,
                is_paused: reported_paused,
                client_name: auth.client_name.clone(),
                device_id: auth.device_id.clone(),
                device_name: client.device_name,
                remote_address: client.remote_ip,
                occurred_at,
            });
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn emit_progress_runtime_and_events(
    state: &ApiState,
    auth: &AuthenticatedUser,
    runtime: &mut PlaybackRuntimeSnapshot,
    report: &PlaybackProgressInfo,
    heartbeat: (HeartbeatPositions, Option<PauseTransition>),
    client: PlaybackClient,
    occurred_at: DateTime<Utc>,
    starting: bool,
    track_changed: bool,
) -> ApiResult<()> {
    let playback_user = runtime.playback_user();
    let item_id = runtime.resolved_item_id;
    let (positions, pause_transition) = heartbeat;
    let capabilities_changed =
        update_playback_runtime_state(state, &auth.session_id, report, false).await?;
    // Always emit a PlaybackReporting progress heartbeat (independent of
    // pause transitions or scrobble state) so continuous uninterrupted playback
    // stays fresh past the 2-minute staleness threshold. Unchanged `(is_paused,
    // play_method)` values are sent as `None` so `PlaybackReportingQueue` can
    // coalesce trailing plain heartbeats in O(1).
    if let Some(user_id) = playback_user {
        let resolved_play_method = resolve_reporting_play_method(
            state,
            report.play_method.as_ref(),
            report.play_session_id.as_deref(),
            &auth.device_id,
            Some(item_id),
        );
        let (delta_paused, delta_play_method) =
            next_progress_heartbeat_deltas(runtime, report, resolved_play_method);
        state
            .inner
            .emit_playback_reporting(PlaybackReportingEvent::Progress {
                session_id: auth.session_id.clone(),
                user_id,
                logical_item_id: Some(runtime.item_id),
                item_id: Some(item_id),
                first_occurred_at: occurred_at,
                play_session_id: report.play_session_id.clone(),
                play_method: delta_play_method,
                is_paused: delta_paused,
                client_name: auth.client_name.clone(),
                device_id: auth.device_id.clone(),
                device_name: client.device_name,
                remote_address: client.remote_ip,
                occurred_at,
            });
    }
    if let Some(transition) = pause_transition {
        let kind = match transition {
            PauseTransition::Paused => emby_core::webhook::PlaybackWebhookKind::Pause,
            PauseTransition::Unpaused => emby_core::webhook::PlaybackWebhookKind::Unpause,
        };
        state
            .inner
            .emit_webhook(emby_core::webhook::WebhookEvent::Playback {
                kind,
                user_id: playback_user,
                item_id,
                library_id: runtime.library_id,
                session_id: auth.session_id.clone(),
                device_id: auth.device_id.clone(),
                position_ticks: positions.effective,
                played_to_completion: report.played_to_completion.unwrap_or(false),
                play_session_id: report.play_session_id.clone(),
                media_source_id: report.media_source_id.clone(),
            });
    }
    if let Some(user_id) = playback_user
        && !runtime.clock.completed()
    {
        state.inner.observe_playback(PlaybackEvent {
            session_id: &auth.session_id,
            play_session_id: report.play_session_id.as_deref(),
            user_id,
            item_id,
            library_id: runtime.library_id,
            run_time_ticks: runtime.run_time_ticks,
            occurred_at,
            change: PlaybackChange::Heartbeat {
                positions,
                transition: pause_transition,
                paused: runtime.clock.paused(),
                starting,
            },
        });
    }
    if starting || pause_transition.is_some() || track_changed || capabilities_changed {
        state.invalidate_active_sessions_snapshot();
    }
    Ok(())
}

async fn apply_playback_stopped(
    state: &ApiState,
    auth: &AuthenticatedUser,
    mut runtime: PlaybackRuntimeSnapshot,
    report: &PlaybackProgressInfo,
    occurred_at: DateTime<Utc>,
) -> ApiResult<()> {
    let playback_user = runtime.playback_user();
    let item_id = runtime.item_id;
    if let Some(user_id) = playback_user {
        maybe_remember_track_selections(state, user_id, &mut runtime, report).await;
    }
    // A cached seek is the original observation, even if Stop arrives after
    // a manual reset. An explicit completion is a new observation.
    let observation = runtime.clock.stop_observation(
        report.position_ticks,
        report.played_to_completion == Some(true),
        occurred_at,
    );
    let position_ticks = observation
        .map(|point| point.ticks)
        .or(report.position_ticks);
    let reported_at = observation.map_or(occurred_at, |point| point.observed_at);
    let played_to_completion = runtime.clock.completed()
        || emby_db::repo::playstate::is_played_to_completion(
            report.position_ticks.unwrap_or(0),
            runtime.run_time_ticks,
            report.played_to_completion,
        );
    // A near-end Start without a subsequent position is not evidence of
    // completion. The repository also applies the threshold on every write.
    let inferred_only = report.position_ticks.is_none()
        && !played_to_completion
        && emby_db::repo::playstate::is_played_to_completion(
            position_ticks.unwrap_or(0),
            runtime.run_time_ticks,
            None,
        );
    // The asynchronous writer only accepts positions for the active item.
    // Commit the final position before clearing that predicate.
    if !runtime.clock.completed()
        && !inferred_only
        && let Some(user_id) = playback_user
    {
        emby_db::repo::playstate::record_playback_progress(
            &state.db,
            user_id,
            item_id,
            position_ticks.unwrap_or(0),
            runtime.run_time_ticks,
            report.played_to_completion,
            reported_at,
        )
        .await?;
        state
            .media_cache
            .invalidate_user_media_read_cache(user_id)
            .await;
    }
    if let Some(user_id) = playback_user {
        state
            .activity_log()
            .record_playback_event(
                &auth.session_id,
                auth.client_name.as_deref(),
                user_id,
                item_id,
                false,
            )
            .await?;
    }
    if emby_db::repo::sessions::clear_now_playing_if_matches(
        &state.db,
        &auth.session_id,
        Some(item_id),
    )
    .await?
    {
        let _ = update_session_runtime_state(state, &auth.session_id, |session_state| {
            session_state.remove(PLAY_QUEUE_STATE_KEY);
            session_state.remove(PLAYER_STATE_KEY);
            session_state.remove(CURRENT_PLAYLIST_ITEM_ID_KEY);
        })
        .await?;
    }

    // No fallible persistence remains. A retry before this point still sees
    // the same item, version, position and completion flag.
    state
        .playback
        .finish(&auth.session_id, item_id, runtime.play_session_id.clone());
    state.invalidate_active_sessions_snapshot();
    if let Some(play_session_id) = runtime.play_session_id.as_deref() {
        // A delegated playback user owns the watch history. The authenticated
        // caller owns the stream, even when another account uses this device.
        state
            .transcode_manager
            .stop_for_caller(play_session_id, auth.user_id, &auth.device_id)
            .await;
    }
    trigger_clouddrive_prefetch_stopped(
        state,
        &auth.session_id,
        runtime.play_session_id.clone(),
        runtime.item_path,
    );
    state
        .inner
        .emit_webhook(emby_core::webhook::WebhookEvent::Playback {
            kind: emby_core::webhook::PlaybackWebhookKind::Stop,
            user_id: playback_user,
            item_id: runtime.resolved_item_id,
            library_id: runtime.library_id,
            session_id: auth.session_id.clone(),
            device_id: auth.device_id.clone(),
            position_ticks,
            played_to_completion,
            play_session_id: runtime.play_session_id.clone(),
            media_source_id: report.media_source_id.clone(),
        });
    if let Some(user_id) = playback_user {
        state
            .inner
            .emit_playback_reporting(PlaybackReportingEvent::Stop {
                session_id: auth.session_id.clone(),
                user_id,
                logical_item_id: Some(item_id),
                item_id: Some(runtime.resolved_item_id),
                play_session_id: runtime.play_session_id.clone(),
                occurred_at,
            });
    }
    if !runtime.clock.completed()
        && let Some(user_id) = playback_user
    {
        state.inner.observe_playback(PlaybackEvent {
            session_id: &auth.session_id,
            play_session_id: runtime.play_session_id.as_deref(),
            user_id,
            item_id: runtime.resolved_item_id,
            library_id: runtime.library_id,
            run_time_ticks: runtime.run_time_ticks,
            occurred_at,
            change: PlaybackChange::Stopped {
                position: position_ticks,
                completed: played_to_completion,
            },
        });
    }
    Ok(())
}

fn queue_progress(state: &ApiState, update: PlaybackProgressUpdate) {
    use tokio::sync::mpsc::error::TrySendError;

    match state.playback_progress_tx.try_send(update) {
        Ok(()) => {}
        Err(TrySendError::Full(update)) => {
            tracing::debug!(session_id = %update.session_id, "playback progress queue full");
        }
        Err(TrySendError::Closed(update)) => {
            tracing::warn!(
                session_id = %update.session_id,
                "playback progress worker channel closed"
            );
        }
    }
}

async fn persist_playback_progress(
    state: &ApiState,
    auth: &AuthenticatedUser,
    runtime: &mut PlaybackRuntimeSnapshot,
    report: &PlaybackProgressInfo,
    occurred_at: DateTime<Utc>,
    legacy: bool,
    starting: bool,
) -> ApiResult<(HeartbeatPositions, Option<PauseTransition>)> {
    let pool = &state.db;
    let session = if runtime.clock.needs_now_playing(report.position_ticks) {
        emby_db::repo::sessions::get_by_id(pool, &auth.session_id)
            .await?
            .map(|row| (row.now_playing_item_id, row.now_playing_position_ticks))
    } else {
        None
    };
    let positions = runtime
        .clock
        .positions(report.position_ticks, runtime.item_id, session);
    if runtime.clock.completed() {
        return Ok((positions, None));
    }
    // A fallback preserves NowPlaying, but cannot advance the timestamp of
    // a resume point or independently indicate completion.
    let pos = positions.reported.unwrap_or(0);
    let completed = emby_db::repo::playstate::is_played_to_completion(
        pos,
        runtime.run_time_ticks,
        report.played_to_completion,
    );
    // The batch writer requires sessions.user_id to match the playback user.
    // Delegated reports must persist directly, just like legacy reports.
    let direct = legacy || (pos > 0 && runtime.user_id != auth.user_id);
    if direct || starting {
        replace_now_playing(
            state,
            &auth.session_id,
            runtime.item_id,
            positions.effective,
        )
        .await?;
    }
    // Completion is durable even if the lossy position channel is full.
    if (completed || (direct && positions.reported.is_some()))
        && let Some(user_id) = runtime.playback_user()
    {
        emby_db::repo::playstate::record_playback_progress(
            pool,
            user_id,
            runtime.item_id,
            positions.effective.unwrap_or(0),
            runtime.run_time_ticks,
            report.played_to_completion,
            occurred_at,
        )
        .await?;
        if completed {
            state.playback.supersede_progress(&auth.session_id);
        }
        state
            .media_cache
            .invalidate_user_media_read_cache(user_id)
            .await;
    } else if pos > 0 {
        queue_progress(
            state,
            PlaybackProgressUpdate {
                write: state.playback.progress_write(&auth.session_id),
                session_id: auth.session_id.clone(),
                user_id: runtime.user_id,
                item_id: runtime.item_id,
                position_ticks: pos,
                run_time_ticks: runtime.run_time_ticks,
                played_to_completion: report.played_to_completion,
                reported_at: occurred_at,
            },
        );
    }

    let transition = runtime
        .clock
        .progress(positions, effective_is_paused(report), occurred_at);
    if completed
        && runtime.clock.complete()
        && let Some(user_id) = runtime.playback_user()
    {
        state.inner.observe_playback(PlaybackEvent {
            session_id: &auth.session_id,
            play_session_id: runtime.play_session_id.as_deref(),
            user_id,
            item_id: runtime.resolved_item_id,
            library_id: runtime.library_id,
            run_time_ticks: runtime.run_time_ticks,
            occurred_at,
            change: PlaybackChange::Stopped {
                position: positions.effective,
                completed: true,
            },
        });
    }
    trigger_clouddrive_prefetch_progress(
        state,
        &auth.session_id,
        runtime.play_session_id.clone(),
        runtime.item_path.clone(),
        pos,
        runtime.run_time_ticks,
    );
    Ok((positions, transition))
}

/// Both endpoint families use the same lifecycle lock and selection rules.
/// No playback side effects are allowed before selecting a valid instance.
async fn handle_playback_report(
    state: &ApiState,
    auth: &AuthenticatedUser,
    kind: PlaybackReportKind,
    query: PlaybackReportQuery,
    body: Bytes,
    legacy_path: Option<(String, String)>,
    client: PlaybackClient,
) -> ApiResult<StatusCode> {
    let occurred_at = Utc::now();
    let Some(body) = parse_playback_body(body) else {
        return Ok(StatusCode::NO_CONTENT);
    };
    let legacy = legacy_path.is_some();
    let (playback_user, mut report) = if let Some((user, id)) = legacy_path {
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
    let kind = match (kind, report.played_to_completion) {
        (PlaybackReportKind::Progress, Some(true)) => PlaybackReportKind::Completion,
        _ => kind,
    };
    let lifecycle_lock = state.playback.lifecycle_lock(&auth.session_id);
    let _lifecycle_guard = lifecycle_lock.lock().await;
    let Some(mut target) = state.playback.target(
        &auth.session_id,
        kind,
        item_id,
        report.play_session_id.as_deref(),
    ) else {
        return Ok(StatusCode::NO_CONTENT);
    };
    let playback_user = bind_playback_user(
        &mut target,
        kind,
        playback_user,
        auth.is_admin && !legacy && query.user_id.is_none(),
    )?;
    tracing::debug!(
        ?kind,
        item_id = target.item_id,
        position_ticks = ?report.position_ticks,
        is_paused = ?effective_is_paused(&report),
        "playback report"
    );
    let starting = target.cached.is_none();
    let reauthorize = legacy
        || kind == PlaybackReportKind::Start
        || (kind == PlaybackReportKind::Stop && item_id.is_some());
    let mut runtime = resolve_runtime(state, playback_user, target, &report, reauthorize).await?;
    match kind {
        PlaybackReportKind::Start => {
            if !legacy {
                report.position_ticks.get_or_insert(0);
            }
            apply_playback_started(state, auth, runtime, &report, client, occurred_at).await?;
        }
        PlaybackReportKind::Progress | PlaybackReportKind::Completion => {
            let heartbeat = persist_playback_progress(
                state,
                auth,
                &mut runtime,
                &report,
                occurred_at,
                legacy,
                starting,
            )
            .await?;
            let prev_audio = runtime.last_audio_stream_index;
            let prev_subtitle = runtime.last_subtitle_stream_index;
            if let Some(user_id) = runtime.playback_user() {
                maybe_remember_track_selections(state, user_id, &mut runtime, &report).await;
            }
            let track_changed = runtime.last_audio_stream_index != prev_audio
                || runtime.last_subtitle_stream_index != prev_subtitle;
            let result = emit_progress_runtime_and_events(
                state,
                auth,
                &mut runtime,
                &report,
                heartbeat,
                client,
                occurred_at,
                starting,
                track_changed,
            )
            .await;
            state.playback.activate(&auth.session_id, runtime);
            result?;
        }
        PlaybackReportKind::Stop => {
            apply_playback_stopped(state, auth, runtime, &report, occurred_at).await?;
        }
    }
    Ok(StatusCode::NO_CONTENT)
}

pub(super) fn playback_report(kind: PlaybackReportKind) -> MethodRouter<ApiState> {
    post(
        move |State(state): State<ApiState>,
              Extension(auth): Extension<AuthenticatedUser>,
              headers: HeaderMap,
              connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
              Query(query): Query<PlaybackReportQuery>,
              body: Bytes| async move {
            let client = PlaybackClient::from_request(&state, &headers, connect_info).await;
            handle_playback_report(&state, &auth, kind, query, body, None, client).await
        },
    )
}

pub(super) async fn ping_playback(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(query): Query<PlaybackPingQuery>,
) -> ApiResult<impl IntoResponse> {
    let play_session_id = required_play_session_id(&query)?;
    let occurred_at = Utc::now();
    state
        .inner
        .emit_playback_reporting(PlaybackReportingEvent::Ping {
            session_id: auth.session_id,
            play_session_id: play_session_id.to_string(),
            first_occurred_at: occurred_at,
            occurred_at,
        });
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn report_playback_stopped(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(query): Query<PlaybackReportQuery>,
    body: Bytes,
) -> ApiResult<StatusCode> {
    handle_playback_report(
        &state,
        &auth,
        PlaybackReportKind::Stop,
        query,
        body,
        None,
        PlaybackClient::default(),
    )
    .await
}

fn sync_snapshot_played_state(
    snapshot: &mut PlaybackRuntimeSnapshot,
    user_id: Uuid,
    target_ids: &[i64],
    played: bool,
) -> bool {
    if snapshot.playback_user() != Some(user_id) {
        return false;
    }
    if !target_ids.contains(&snapshot.item_id) && !target_ids.contains(&snapshot.resolved_item_id) {
        return false;
    }
    if played {
        snapshot.clock.complete();
    } else {
        snapshot.clock.reset();
    }
    true
}

fn sync_cached_session_played_state(
    state: &ApiState,
    session_id: &str,
    user_id: Uuid,
    target_ids: &[i64],
    played: bool,
) {
    if let Some(PlaybackTarget {
        cached: Some(mut active),
        ..
    }) = state
        .playback
        .target(session_id, PlaybackReportKind::Progress, None, None)
        && sync_snapshot_played_state(&mut active, user_id, target_ids, played)
    {
        state.playback.supersede_progress(session_id);
        state.playback.activate(session_id, active);
    }
}

async fn set_item_played(
    state: ApiState,
    auth: AuthenticatedUser,
    user_id_str: String,
    id_str: String,
    played: bool,
) -> ApiResult<impl IntoResponse> {
    let pool = &state.db;
    let user_id = parse_user_uuid(&user_id_str)?;
    let item_id = parse_session_media_id(&state, &id_str).await?;
    require_user_scope(&auth, user_id, "update")?;
    let item = require_item_access(state.catalog_access(), user_id, item_id).await?;
    let target_ids = if matches!(item.r#type.as_str(), "Series" | "Season") {
        let mut ids = emby_db::repo::items::get_item_tree_ids(pool, item_id).await?;
        if !ids.contains(&item_id) {
            ids.push(item_id);
        }
        ids
    } else {
        vec![item_id]
    };
    let now = chrono::Utc::now();
    {
        let lifecycle_lock = state.playback.lifecycle_lock(&auth.session_id);
        let _lifecycle_guard = lifecycle_lock.lock().await;
        if played {
            emby_db::repo::playstate::mark_played_many(pool, user_id, &target_ids, now).await?;
        } else {
            emby_db::repo::playstate::mark_unplayed_many(pool, user_id, &target_ids).await?;
        }
        sync_cached_session_played_state(&state, &auth.session_id, user_id, &target_ids, played);
    }
    if let Ok(active_rows) = emby_db::repo::sessions::get_active(pool).await {
        for row in active_rows {
            if row.id != auth.session_id
                && (row.user_id == Some(user_id)
                    || row
                        .now_playing_item_id
                        .is_some_and(|np_id| target_ids.contains(&np_id)))
            {
                let lock = state.playback.lifecycle_lock(&row.id);
                let _guard = lock.lock().await;
                sync_cached_session_played_state(&state, &row.id, user_id, &target_ids, played);
            }
        }
    }
    state
        .media_cache
        .invalidate_user_media_read_cache(user_id)
        .await;
    state
        .inner
        .emit_webhook(emby_core::webhook::WebhookEvent::ItemUserData {
            kind: if played {
                emby_core::webhook::ItemUserDataWebhookKind::MarkPlayed
            } else {
                emby_core::webhook::ItemUserDataWebhookKind::MarkUnplayed
            },
            user_id,
            item_id,
            library_id: Some(item.library_id),
            device_id: auth.device_id.clone(),
            is_favorite: None,
        });
    state
        .inner
        .emit_scrobble(emby_core::scrobble::ScrobbleEvent::PlaystateChanged {
            user_id,
            item_ids: target_ids,
            library_id: Some(item.library_id),
            played,
            occurred_at: now,
        });
    let data = emby_catalog::user_data::build_user_item_data_json(pool, user_id, item_id).await?;
    Ok(Json(data))
}

pub(super) async fn mark_played(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((user_id_str, id_str)): Path<(String, String)>,
) -> ApiResult<impl IntoResponse> {
    set_item_played(state, auth, user_id_str, id_str, true).await
}

pub(super) async fn mark_unplayed(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((user_id_str, id_str)): Path<(String, String)>,
) -> ApiResult<impl IntoResponse> {
    set_item_played(state, auth, user_id_str, id_str, false).await
}

pub(super) fn legacy_playback_report(kind: PlaybackReportKind) -> MethodRouter<ApiState> {
    post(
        move |State(state): State<ApiState>,
              Extension(auth): Extension<AuthenticatedUser>,
              headers: HeaderMap,
              connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
              Path(path): Path<(String, String)>,
              Query(query): Query<PlaybackReportQuery>,
              body: Bytes| async move {
            let client = PlaybackClient::from_request(&state, &headers, connect_info).await;
            handle_playback_report(&state, &auth, kind, query, body, Some(path), client).await
        },
    )
}

pub(super) async fn report_user_stopped(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(path): Path<(String, String)>,
    Query(query): Query<PlaybackReportQuery>,
    body: Bytes,
) -> ApiResult<StatusCode> {
    handle_playback_report(
        &state,
        &auth,
        PlaybackReportKind::Stop,
        query,
        body,
        Some(path),
        PlaybackClient::default(),
    )
    .await
}

pub(super) async fn update_user_data(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((user_id_str, item_id_str)): Path<(String, String)>,
    Json(body): Json<Value>,
) -> ApiResult<impl IntoResponse> {
    let user_id = parse_user_uuid(&user_id_str)?;
    let item_id = parse_session_media_id(&state, &item_id_str).await?;
    require_user_scope(&auth, user_id, "update")?;
    let item = require_item_access(state.catalog_access(), user_id, item_id).await?;
    let explicit_played = body.get("Played").and_then(|value| value.as_bool());
    let previous_played =
        if explicit_played.is_some() && state.inner.has_active_scrobble_user(user_id) {
            emby_db::repo::playstate::get(&state.db, user_id, item_id)
                .await?
                .map(|row| row.played)
                .unwrap_or(false)
        } else {
            false
        };
    let playback_position = body
        .get("PlaybackPositionTicks")
        .and_then(|value| value.as_i64())
        .unwrap_or(0)
        .max(0);
    let played = explicit_played.unwrap_or(false);
    let play_count = body
        .get("PlayCount")
        .and_then(|value| value.as_i64())
        .and_then(|value| i32::try_from(value).ok())
        .map(|count| count.max(0));
    emby_db::repo::playstate::update_from_user_data(
        &state.db,
        user_id,
        item_id,
        playback_position,
        played,
        play_count,
    )
    .await?;
    state
        .media_cache
        .invalidate_user_media_read_cache(user_id)
        .await;
    if let Some(new_played) = explicit_played
        && new_played != previous_played
    {
        state
            .inner
            .emit_scrobble(emby_core::scrobble::ScrobbleEvent::PlaystateChanged {
                user_id,
                item_ids: vec![item_id],
                library_id: Some(item.library_id),
                played: new_played,
                occurred_at: chrono::Utc::now(),
            });
    }
    Ok(StatusCode::NO_CONTENT)
}

fn trigger_clouddrive_prefetch_start(
    state: &ApiState,
    session_id: &str,
    play_session_id: Option<String>,
    item_path: Option<String>,
) {
    let Some(path) = item_path.filter(|p| !p.trim().is_empty()) else {
        return;
    };
    state
        .clouddrive
        .spawn_playback_start(session_id.to_string(), play_session_id, path);
}

fn trigger_clouddrive_prefetch_progress(
    state: &ApiState,
    session_id: &str,
    play_session_id: Option<String>,
    item_path: Option<String>,
    position_ticks: i64,
    run_time_ticks: Option<i64>,
) {
    let Some(path) = item_path.filter(|p| !p.trim().is_empty()) else {
        return;
    };
    state.clouddrive.spawn_playback_progress(
        session_id.to_string(),
        play_session_id,
        path,
        position_ticks,
        run_time_ticks,
    );
}

fn trigger_clouddrive_prefetch_stopped(
    state: &ApiState,
    session_id: &str,
    play_session_id: Option<String>,
    item_path: Option<String>,
) {
    // A pathless stop clears all markers for the session, including unrelated local files.
    if item_path.is_some() {
        state
            .clouddrive
            .spawn_playback_stopped(session_id.to_string(), play_session_id, item_path);
    }
}

struct ItemTrackContext {
    item_id: i64,
    series_id: Option<i64>,
    media_path: Option<String>,
    streams: Vec<emby_dto::media_source::MediaStream>,
}

async fn load_effective_track_preferences(
    state: &ApiState,
    user_id: Uuid,
) -> Option<emby_playback::track_selection::EffectiveTrackPreferences> {
    let user = match emby_db::repo::users::get_by_id(&state.db, user_id).await {
        Ok(Some(user)) => user,
        Ok(None) => return None,
        Err(error) => {
            tracing::warn!(%user_id, %error, "Failed to read user track memory preferences");
            return None;
        }
    };
    let global_prefs = match state
        .runtime_config
        .read()
        .await
        .playback_track_preferences
        .clone()
    {
        Ok(prefs) => prefs,
        Err(error) => {
            tracing::warn!(%error,"Skipping track memory update with invalid global preferences");
            return None;
        }
    };
    Some(
        emby_playback::track_selection::EffectiveTrackPreferences::resolve(
            &global_prefs,
            &user.configuration,
        ),
    )
}

fn item_media_streams(
    row: &emby_db::models::MediaItemRow,
) -> Vec<emby_dto::media_source::MediaStream> {
    let stored_streams: Vec<emby_dto::media_source::MediaStream> =
        emby_catalog::item_dto::decode_jsonb_or_default(
            row.id,
            "media_streams",
            &row.media_streams,
        );
    if !stored_streams.is_empty() {
        return emby_catalog::item_dto::normalize_media_streams(stored_streams);
    }
    let stored_sources: Vec<emby_dto::media_source::MediaSourceInfo> =
        emby_catalog::item_dto::decode_jsonb_or_default(
            row.id,
            "media_sources",
            &row.media_sources,
        );
    stored_sources
        .into_iter()
        .find(|source| !source.media_streams.is_empty())
        .map(|source| emby_catalog::item_dto::normalize_media_streams(source.media_streams))
        .unwrap_or_default()
}

async fn load_item_track_context(
    state: &ApiState,
    user_id: Uuid,
    runtime: &PlaybackRuntimeSnapshot,
) -> Option<ItemTrackContext> {
    let item = match emby_db::repo::items::get_by_id(&state.db, runtime.resolved_item_id).await {
        Ok(item) => item,
        Err(error) => {
            tracing::warn!(
                %user_id,
                item_id = runtime.resolved_item_id,
                %error,
                "Failed to load media item while remembering track selection"
            );
            return None;
        }
    };
    let series_id = item
        .as_ref()
        .and_then(|row| row.series_id)
        .or(runtime.series_id);
    let media_path = item
        .as_ref()
        .and_then(|row| row.play_path().map(str::to_owned));
    let streams = item.as_ref().map(item_media_streams).unwrap_or_default();
    Some(ItemTrackContext {
        item_id: runtime.item_id,
        series_id,
        media_path,
        streams,
    })
}

async fn compute_default_selected_tracks(
    state: &ApiState,
    user_id: Uuid,
    ctx: &ItemTrackContext,
    effective_prefs: &emby_playback::track_selection::EffectiveTrackPreferences,
) -> emby_db::DbResult<emby_playback::track_selection::SelectedTracks> {
    let remembered_rows = emby_db::repo::track_selections::get_for_playback(
        &state.db,
        user_id,
        ctx.item_id,
        ctx.series_id,
    )
    .await?;
    let remembered = emby_playback::track_selection::RememberedTracks::from_rows(&remembered_rows);
    Ok(emby_playback::track_selection::select_default_tracks(
        &ctx.streams,
        ctx.media_path.as_deref(),
        effective_prefs,
        &remembered,
        None,
        None,
    ))
}

async fn persist_reported_tracks(
    state: &ApiState,
    user_id: Uuid,
    ctx: &ItemTrackContext,
    audio_index: Option<i32>,
    subtitle_index: Option<i32>,
) {
    emby_playback::track_selection::persist_track_selections(
        &state.db,
        user_id,
        ctx.item_id,
        ctx.series_id,
        &ctx.streams,
        ctx.media_path.as_deref(),
        emby_playback::track_selection::SelectedTracks {
            audio_index,
            subtitle_index,
        },
    )
    .await;
}

async fn maybe_remember_track_selections(
    state: &ApiState,
    user_id: Uuid,
    runtime: &mut PlaybackRuntimeSnapshot,
    report: &PlaybackProgressInfo,
) {
    let audio_changed = report.audio_stream_index.is_some()
        && report.audio_stream_index != runtime.last_audio_stream_index;
    let subtitle_changed = report.subtitle_stream_index.is_some()
        && report.subtitle_stream_index != runtime.last_subtitle_stream_index;
    if !audio_changed && !subtitle_changed {
        return;
    }
    let audio_initial = runtime.last_audio_stream_index.is_none();
    let subtitle_initial = runtime.last_subtitle_stream_index.is_none();
    if audio_changed {
        runtime.last_audio_stream_index = report.audio_stream_index;
    }
    if subtitle_changed {
        runtime.last_subtitle_stream_index = report.subtitle_stream_index;
    }
    let Some(effective_prefs) = load_effective_track_preferences(state, user_id).await else {
        return;
    };
    let mut audio_index = audio_changed
        .then_some(report.audio_stream_index)
        .flatten()
        .filter(|_| effective_prefs.remember_audio_selections);
    let mut subtitle_index = subtitle_changed
        .then_some(report.subtitle_stream_index)
        .flatten()
        .filter(|_| effective_prefs.remember_subtitle_selections);
    if audio_index.is_none() && subtitle_index.is_none() {
        return;
    }
    let Some(ctx) = load_item_track_context(state, user_id, runtime).await else {
        return;
    };
    let check_audio_initial = audio_index.is_some() && audio_initial;
    let check_subtitle_initial = subtitle_index.is_some() && subtitle_initial;
    if check_audio_initial || check_subtitle_initial {
        let default_selected = match compute_default_selected_tracks(
            state,
            user_id,
            &ctx,
            &effective_prefs,
        )
        .await
        {
            Ok(selected) => selected,
            Err(error) => {
                tracing::warn!(%user_id, %error, "Skipping track memory update after failed selection read");
                return;
            }
        };
        if check_audio_initial && audio_index == default_selected.audio_index {
            audio_index = None;
        }
        if check_subtitle_initial
            && subtitle_index.filter(|&index| index >= 0) == default_selected.subtitle_index
        {
            subtitle_index = None;
        }
    }
    persist_reported_tracks(state, user_id, &ctx, audio_index, subtitle_index).await;
}

#[cfg(test)]
mod playstate_unit_tests {
    use super::*;
    use emby_app::playback_reporting::PlaybackReportingQueue;

    #[test]
    fn heartbeat_deltas_follow_the_wire_instance_and_are_session_local() {
        let mut runtime = PlaybackRuntimeSnapshot::default();
        let mut report = PlaybackProgressInfo {
            is_paused: Some(true),
            ..Default::default()
        };
        assert_eq!(
            next_progress_heartbeat_deltas(&mut runtime, &report, None).0,
            Some(true)
        );
        assert_eq!(
            next_progress_heartbeat_deltas(&mut runtime, &report, None).0,
            None
        );
        report.play_session_id = Some("late".into());
        assert_eq!(
            next_progress_heartbeat_deltas(&mut runtime, &report, None).0,
            Some(true)
        );
        let mut independent = PlaybackRuntimeSnapshot::default();
        assert_eq!(
            next_progress_heartbeat_deltas(&mut independent, &report, None).0,
            Some(true)
        );
    }

    #[test]
    fn unchanged_heartbeats_emit_none_deltas_enabling_o1_queue_coalescing() {
        let mut last_paused = Some(false);
        let mut last_method = Some("DirectPlay".to_string());

        // Repeated unpaused DirectPlay heartbeats produce `(None, None)` -> plain heartbeats.
        assert_eq!(
            compute_heartbeat_deltas(
                &mut last_paused,
                &mut last_method,
                Some(false),
                Some("DirectPlay".into()),
            ),
            (None, None)
        );

        let queue = PlaybackReportingQueue::with_capacity(8);
        let uid = Uuid::new_v4();
        let base = Utc::now();
        for step in 0..5 {
            let (is_paused, play_method) = compute_heartbeat_deltas(
                &mut last_paused,
                &mut last_method,
                Some(false),
                Some("DirectPlay".into()),
            );
            let at = base + chrono::Duration::seconds(step * 10);
            assert!(queue.enqueue(PlaybackReportingEvent::Progress {
                session_id: "sess-1".into(),
                user_id: uid,
                logical_item_id: Some(42),
                item_id: Some(42),
                play_session_id: Some("ps-1".into()),
                play_method,
                is_paused,
                client_name: None,
                device_id: "dev-1".into(),
                device_name: None,
                remote_address: None,
                first_occurred_at: at,
                occurred_at: at,
            }));
        }
        let (batch, _) = queue.pop_batch(16);
        assert_eq!(
            batch.len(),
            1,
            "5 unchanged heartbeats must coalesce into 1"
        );

        // Pause transition and play-method switch emit explicit deltas.
        assert_eq!(
            compute_heartbeat_deltas(
                &mut last_paused,
                &mut last_method,
                Some(true),
                Some("Transcode".into()),
            ),
            (Some(true), Some("Transcode".into()))
        );
        assert_eq!(
            compute_heartbeat_deltas(
                &mut last_paused,
                &mut last_method,
                Some(true),
                Some("Transcode".into()),
            ),
            (None, None)
        );
    }

    #[test]
    fn sync_snapshot_played_state_updates_matching_active_runtime() {
        let uid = Uuid::new_v4();
        let mut snap = PlaybackRuntimeSnapshot {
            user_id: uid,
            item_id: 100,
            resolved_item_id: 101,
            ..Default::default()
        };

        snap.clock.start(Some(500_000_000), false, Utc::now());
        assert!(!sync_snapshot_played_state(
            &mut snap,
            Uuid::new_v4(),
            &[100],
            true
        ));
        assert!(!sync_snapshot_played_state(&mut snap, uid, &[999], true));
        assert!(!snap.clock.completed());

        assert!(sync_snapshot_played_state(&mut snap, uid, &[101], true));
        assert!(snap.clock.completed());
        assert!(
            snap.clock
                .stop_observation(None, false, Utc::now())
                .is_none()
        );

        assert!(sync_snapshot_played_state(&mut snap, uid, &[100], false));
        assert!(!snap.clock.completed());
        assert!(
            snap.clock
                .stop_observation(None, false, Utc::now())
                .is_none()
        );
    }

    #[test]
    fn omitted_is_paused_preserves_the_instance_until_explicit_resume() {
        use emby_dto::enums::ProgressEvent;
        let mut clock = emby_playback::PlaybackClock::default();
        let now = DateTime::UNIX_EPOCH;
        clock.start(None, true, now);
        for event_name in [
            None,
            Some(ProgressEvent::AudioTrackChange),
            Some(ProgressEvent::TimeUpdate),
        ] {
            let report = PlaybackProgressInfo {
                event_name,
                ..Default::default()
            };
            let positions = clock.positions(None, 42, None);
            assert_eq!(
                clock.progress(positions, effective_is_paused(&report), now),
                None
            );
            assert!(clock.paused());
        }
        for report in [
            PlaybackProgressInfo {
                is_paused: Some(false),
                ..Default::default()
            },
            PlaybackProgressInfo {
                event_name: Some(ProgressEvent::Unpause),
                ..Default::default()
            },
        ] {
            clock.start(None, true, now);
            let positions = clock.positions(None, 42, None);
            assert_eq!(
                clock.progress(positions, effective_is_paused(&report), now),
                Some(PauseTransition::Unpaused)
            );
        }
    }
}
