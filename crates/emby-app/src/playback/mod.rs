//! One playback lifecycle for current and legacy clients.
mod capabilities;
mod plan;
mod publish;
#[cfg(test)]
mod tests;
mod tracks;
mod user_data;

use crate::{
    AppError, AppResult,
    playback_reporting::PlaybackReportingEvent,
    runtime::{JobRuntime, PlaybackEvents, RuntimeConfigStore, ServiceFactory},
    sessions::SessionUpdates,
};
pub use capabilities::PlayerUpdate;
use capabilities::effective_is_paused;
use chrono::{DateTime, Utc};
use emby_catalog::{
    access::{AccessService, require_item_with_permissions},
    resource_ids::parse_media_id,
};
use emby_db::{
    models::MediaItemRow,
    repo::{
        items,
        playstate::{self, HistoryWrite, NowPlaying, PlaybackActivity, ReportWrite},
        track_selections::TrackSelectionWrite,
    },
};
use emby_dto::session::PlaybackProgressInfo;
use emby_playback::{
    HeartbeatPositions, PauseTransition, PlaybackChange, PlaybackEvent, PlaybackRuntimeSnapshot,
    PlaybackTarget, ReportedHeartbeat, SessionBinding,
};
use emby_playback::{PlaybackReportKind, PlaybackRuntime, progress::PlaybackProgressUpdate};
use plan::Action;
use std::sync::Arc;
pub use user_data::UserDataChange;
use uuid::Uuid;

#[derive(Clone)]
pub struct PlaybackService {
    db: emby_db::PgPool,
    authorization: emby_catalog::AuthorizationCache,
    media_cache: emby_catalog::MediaReadCache,
    runtime_config: Arc<RuntimeConfigStore>,
    jobs: JobRuntime,
    events: PlaybackEvents,
    reporting_queue: Option<crate::playback_reporting::PlaybackReportingQueue>,
    playback_progress_tx: tokio::sync::mpsc::Sender<PlaybackProgressUpdate>,
    playback: Arc<PlaybackRuntime>,
    streams: crate::streaming::StreamSlots,
    sessions: Arc<SessionUpdates>,
    transcode_manager: Arc<emby_media::transcode::TranscodeManager>,
    clouddrive: Arc<emby_clouddrive::CloudDriveService>,
}

pub struct PlaybackCaller {
    pub user_id: Uuid,
    pub session_id: String,
    pub device_id: String,
    pub client_name: Option<String>,
    pub is_api_key: bool,
}

impl PlaybackCaller {
    /// User-bound API keys without a known `DeviceId` (`device_id == "unknown"`)
    /// do not persist a `sessions` row (`token.rs`). Their progress must bypass
    /// the session-joined batch writer and commit directly.
    pub(super) fn has_persisted_session(&self) -> bool {
        !(self.is_api_key && self.device_id == "unknown")
    }

    /// Authoritative transcode ownership key matching `AuthenticatedUser::stream_owner_device_id`.
    pub(super) fn stream_owner_device_id(&self) -> &str {
        if self.is_api_key && self.device_id == "unknown" {
            &self.session_id
        } else {
            &self.device_id
        }
    }
}

#[derive(Default)]
pub struct PlaybackClient {
    pub remote_ip: Option<String>,
    pub device_name: Option<String>,
}

pub struct PlaybackReport {
    pub kind: PlaybackReportKind,
    pub item_id: Option<i64>,
    pub report: PlaybackProgressInfo,
    pub legacy: bool,
    pub client: PlaybackClient,
    /// Monotonic ingress timestamp captured at HTTP route entry (before any
    /// async client IP resolution or lock wait) for out-of-order rejection.
    pub received_at: tokio::time::Instant,
    /// Wall-clock timestamp strictly for persisted DB rows and event logs.
    pub occurred_at: DateTime<Utc>,
    pub playback_user: Option<Uuid>,
    pub inherit: bool,
}

#[derive(Clone, Copy, Default)]
pub(super) struct PublishFlags {
    pub(super) changed: bool,
    pub(super) rebound_db: bool,
}

pub(super) fn is_stale_monotonic_report(
    kind: PlaybackReportKind,
    received_at: tokio::time::Instant,
    session_last_received_at: Option<tokio::time::Instant>,
) -> bool {
    matches!(
        kind,
        PlaybackReportKind::Progress | PlaybackReportKind::Completion
    ) && session_last_received_at.is_some_and(|last| received_at < last)
}

struct PendingCapabilities {
    value: serde_json::Value,
    _guard: tokio::sync::OwnedMutexGuard<()>,
}

struct PendingReport {
    action: Action,
    activity: Option<PlaybackActivity>,
    capabilities: Option<PendingCapabilities>,
    tracks: Option<TrackSelectionWrite>,
    version_changed: bool,
}

impl ServiceFactory {
    pub fn playback_service(
        &self,
        playback: Arc<PlaybackRuntime>,
        sessions: Arc<SessionUpdates>,
        transcode_manager: Arc<emby_media::transcode::TranscodeManager>,
        clouddrive: Arc<emby_clouddrive::CloudDriveService>,
    ) -> PlaybackService {
        PlaybackService {
            db: self.db.clone(),
            authorization: self.authorization.clone(),
            media_cache: self.media_cache.clone(),
            runtime_config: self.runtime_config.clone(),
            jobs: self.jobs.clone(),
            events: self.playback_events(),
            reporting_queue: self.playback_reporting_queue.clone(),
            playback_progress_tx: self.playback_progress_tx.clone(),
            streams: self.session_cache.streams.clone(),
            playback,
            sessions,
            transcode_manager,
            clouddrive,
        }
    }
}
impl PlaybackService {
    fn catalog_access(&self) -> AccessService<'_> {
        AccessService {
            db: &self.db,
            authorization: &self.authorization,
        }
    }

    pub fn ping(&self, user_id: Uuid, session_id: String, play_session_id: String) {
        self.streams
            .report(user_id, &session_id, None, Some(&play_session_id), false);
        let occurred_at = Utc::now();
        self.events
            .emit_playback_reporting(PlaybackReportingEvent::Ping {
                session_id,
                play_session_id,
                first_occurred_at: occurred_at,
                occurred_at,
            });
    }

    /// Transport ownership is independent of watch-history eligibility. Detach
    /// under the lifecycle guard before a fallible lookup or durable write.
    fn stop_transport(
        &self,
        auth: &PlaybackCaller,
        requested: Option<&str>,
        item: Option<i64>,
        cached: Option<&PlaybackRuntimeSnapshot>,
    ) {
        let play_id = requested.or_else(|| cached.and_then(|r| r.play_session_id.as_deref()));
        let items = cached
            .map(|r| (r.item_id, r.resolved_item_id))
            .or_else(|| item.map(|id| (id, id)));
        // A mismatched item cannot stop the active instance. A superseded
        // explicit ID can still retire its own transport.
        if cached.is_none()
            && item.is_some()
            && let Some(active) = self
                .playback
                .target(&auth.session_id, PlaybackReportKind::Progress, None, None)
                .and_then(|target| target.cached)
            && (requested.is_none() || requested == active.play_session_id.as_deref())
        {
            return;
        }
        self.transcode_manager.cancel_reported_playback(
            &auth.session_id,
            auth.user_id,
            auth.stream_owner_device_id(),
            play_id,
            items.map(|(_, resolved)| resolved),
        );
        let path = cached.and_then(|r| r.item_path.clone());
        if play_id.is_some() || path.is_some() || items.is_none() {
            self.clouddrive.spawn_playback_stopped(
                auth.session_id.clone(),
                play_id.map(str::to_owned),
                path,
            );
        }
        let quota_items = if cached.is_none() && play_id.is_some() {
            None
        } else {
            items
        };
        self.streams
            .report(auth.user_id, &auth.session_id, quota_items, play_id, true);
    }

    pub async fn report(self, auth: PlaybackCaller, mut input: PlaybackReport) -> AppResult<bool> {
        let kind = match (input.kind, input.report.played_to_completion) {
            (PlaybackReportKind::Progress, Some(true)) => PlaybackReportKind::Completion,
            (kind, _) => kind,
        };
        input.kind = kind;
        if let Some(id) = &input.report.play_session_id
            && (id.trim().is_empty() || id.trim() != id)
        {
            input.report.play_session_id = (!id.trim().is_empty()).then(|| id.trim().to_owned());
        }
        let guard = self
            .playback
            .lifecycle_lock(&auth.session_id)
            .lock_owned()
            .await;
        let target = self.playback.target(
            &auth.session_id,
            kind,
            input.item_id,
            input.report.play_session_id.as_deref(),
        );
        if kind == PlaybackReportKind::Stop {
            let play_id = input.report.play_session_id.as_deref();
            if play_id.is_none()
                && target
                    .as_ref()
                    .is_some_and(|t| t.is_stale_report(input.received_at))
            {
                return Ok(false);
            }
            self.stop_transport(
                &auth,
                play_id,
                input.item_id,
                target.as_ref().and_then(|t| t.cached.as_ref()),
            );
        }
        let Some(mut target) = target else {
            return Ok(kind == PlaybackReportKind::Stop);
        };
        let session_last_received_at = target.session_last_received_at;
        if is_stale_monotonic_report(kind, input.received_at, session_last_received_at) {
            return Ok(false);
        }
        let user = bind_playback_user(&mut target, kind, input.playback_user, input.inherit)?;
        let binding = target.binding;
        if kind == PlaybackReportKind::Start
            && binding == SessionBinding::Unbound
            && session_last_received_at.is_some_and(|last| input.received_at < last)
        {
            return Ok(false);
        }
        let fresh_start = binding == SessionBinding::Unbound;
        let previous_resolved_item_id = target.cached.as_ref().map(|c| c.resolved_item_id);
        let reauthorize = input.legacy
            || kind == PlaybackReportKind::Start
            || (kind == PlaybackReportKind::Stop && input.item_id.is_some());
        let (mut runtime, resolved) =
            resolve_runtime(&self, user, target, kind, &input.report, reauthorize).await?;
        if kind == PlaybackReportKind::Start {
            input.kind = plan::normalize_start(&runtime, &mut input.report, input.legacy);
            if is_stale_monotonic_report(input.kind, input.received_at, session_last_received_at) {
                return Ok(false);
            }
        }
        let action = self.plan(&auth, &input, &runtime, binding).await?;
        let activity = match (runtime.playback_user(), action) {
            (Some(user_id), Action::Start { .. } | Action::Stop { .. }) => {
                crate::activity::ActivityLog::new(&self.db, &self.runtime_config)
                    .prepare_playback_activity(
                        &auth.session_id,
                        auth.client_name.as_deref(),
                        user_id,
                        runtime.item_id,
                        resolved.as_ref(),
                        input.kind == PlaybackReportKind::Start,
                    )
                    .await?
            }
            _ => None,
        };
        let tracks = tracks::prepare(&self, &mut runtime, &input.report, resolved).await?;
        let capabilities = self
            .stage_player_update(&auth.session_id, &input, fresh_start)
            .await?;
        let version_changed = input.kind != PlaybackReportKind::Stop
            && previous_resolved_item_id != Some(runtime.resolved_item_id);
        // A time update only publishes in memory. Once a durable change can
        // begin, keep its session guard even if the HTTP future is cancelled.
        if !action.writes() && capabilities.is_none() && tracks.is_none() {
            let _admission = if version_changed {
                Some(self.playback.admit_version(runtime.resolved_item_id).await)
            } else {
                None
            };
            self.publish(&auth, input, runtime, action, PublishFlags::default());
            return Ok(true);
        }
        let pending = PendingReport {
            action,
            activity,
            capabilities,
            tracks,
            version_changed,
        };
        let jobs = self.jobs.clone();
        jobs.run_owned(async move {
            let _guard = guard;
            self.apply(auth, input, runtime, pending).await?;
            Ok(true)
        })
        .await
    }

    async fn apply(
        &self,
        auth: PlaybackCaller,
        input: PlaybackReport,
        runtime: PlaybackRuntimeSnapshot,
        pending: PendingReport,
    ) -> AppResult<()> {
        let PendingReport {
            action,
            activity,
            capabilities,
            tracks,
            version_changed,
        } = pending;
        let id = &auth.session_id;
        let history = action.history(&runtime, &input);
        let writes_history = history.is_some();
        let starting = matches!(
            action,
            Action::Start { .. } | Action::Progress { starting: true, .. }
        );
        let switching_active = self
            .playback
            .target(id, PlaybackReportKind::Progress, None, None)
            .and_then(|t| t.cached)
            .is_some_and(|active| active.resolved_item_id != runtime.resolved_item_id);
        let _admission = if starting
            || capabilities.is_some()
            || version_changed
            || (input.kind != PlaybackReportKind::Stop && switching_active)
        {
            Some(self.playback.admit_version(runtime.resolved_item_id).await)
        } else {
            None
        };
        let previous = starting
            .then(|| self.playback.pending_before_switch(id, &runtime))
            .flatten();
        let previous_user = previous.as_ref().map(|update| update.user_id);
        let mut changed = tracks.is_some();
        let written = playstate::commit_report(
            &self.db,
            ReportWrite {
                session_id: id,
                item_id: runtime.item_id,
                now_playing: action
                    .now_playing(capabilities.as_ref().map(|pending| &pending.value)),
                previous: previous.map(|update| {
                    (
                        update.item_id,
                        HistoryWrite::Progress {
                            user_id: update.user_id,
                            version_id: update.version_id,
                            position: update.position_ticks,
                            duration: update.run_time_ticks,
                            completed: update.played_to_completion,
                            at: update.reported_at,
                        },
                    )
                }),
                history,
                activity,
                tracks,
            },
        )
        .await?;
        if let Some(pending) = capabilities
            && written
        {
            self.sessions
                .cache_session_capabilities(id, pending.value.into());
            changed = true;
        }
        if action.replaces_progress() {
            self.playback.supersede_progress(id);
        }
        let current_user = runtime.playback_user().filter(|_| writes_history);
        if let Some(user) = previous_user.filter(|user| Some(*user) != current_user) {
            self.media_cache
                .invalidate_user_media_read_cache(user)
                .await;
        }
        if let Some(user) = current_user {
            self.media_cache
                .invalidate_user_media_read_cache(user)
                .await;
        }
        let rebound_db = written
            && matches!(
                action,
                Action::Start { .. } | Action::Progress { replace: true, .. }
            );
        self.publish(
            &auth,
            input,
            runtime,
            action,
            PublishFlags {
                changed,
                rebound_db,
            },
        );
        Ok(())
    }

    // Control commands and reports update distinct fields of the same JSON.
    // Hand the per-session guard to the commit owner only for a changed document.
    async fn stage_player_update(
        &self,
        id: &str,
        input: &PlaybackReport,
        starting: bool,
    ) -> AppResult<Option<PendingCapabilities>> {
        let kind = if starting && input.kind == PlaybackReportKind::Progress {
            PlaybackReportKind::Start
        } else {
            input.kind
        };
        let Some(update) = PlayerUpdate::from_report(&input.report, kind) else {
            return Ok(None);
        };
        let guard = self.sessions.session_runtime_lock(id).lock_owned().await;
        let Some(previous) = self.capabilities(id).await? else {
            return Ok(None);
        };
        if update.repeats_state(&previous) {
            return Ok(None);
        }
        let mut value = (*previous).clone();
        update.apply(&mut value)?;
        Ok((value != *previous).then_some(PendingCapabilities {
            value,
            _guard: guard,
        }))
    }

    async fn capabilities(&self, id: &str) -> AppResult<Option<Arc<serde_json::Value>>> {
        if let Some(value) = self.sessions.cached_session_capabilities(id) {
            return Ok(Some(value));
        }
        let Some(capabilities) = emby_db::repo::sessions::capabilities(&self.db, id).await? else {
            return Ok(None);
        };
        let value = Arc::new(capabilities);
        self.sessions.cache_session_capabilities(id, value.clone());
        Ok(Some(value))
    }
}

/// Start identifies the actual file. A late or omitted ID is compatible
/// with the tracker, but only an explicit instance can suppress a play count.
pub(crate) fn same_playback_start(
    previous_file: i64,
    previous_id: Option<&str>,
    file: i64,
    id: Option<&str>,
) -> bool {
    previous_file == file
        && previous_id
            .zip(id)
            .is_none_or(|(previous, current)| previous == current)
}

async fn resolve_report_source(
    db: &emby_db::PgPool,
    item: MediaItemRow,
    media_source_id: Option<&str>,
) -> AppResult<MediaItemRow> {
    let Some(ms_id) = media_source_id
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return Ok(item);
    };
    // PlaybackInfo derives this source ID from the authorized version.
    // A bare number can also be an explicit alias on another version.
    if ms_id == format!("mediasource_{}", item.id) {
        return Ok(item);
    }
    // Resolve the exact physical version when MediaSourceId matches a sibling
    // version of this entity in the same library (either `mediasource_<id>` /
    // `media_sources[*].Id` or a direct decimal version ID). Fall back to the
    // authorized item rather than rejecting playback reports from clients that
    // send opaque or stale MediaSourceId values.
    if let Some(source_item) = items::get_by_entity_media_source_id(
        db,
        item.entity_id,
        ms_id,
        items::MediaItemFields::PLAYBACK,
    )
    .await?
        && source_item.library_id == item.library_id
    {
        return Ok(source_item);
    }
    if let Some(alt_id) = parse_media_id(ms_id)
        && alt_id != item.id
        && let Some(source_item) =
            items::get_by_id_projected(db, alt_id, items::MediaItemFields::PLAYBACK).await?
        && source_item.entity_id == item.entity_id
        && source_item.library_id == item.library_id
    {
        return Ok(source_item);
    }
    Ok(item)
}

/// Only a new Start may reassign an active instance. An administrator can
/// omit the delegated user on continuations, including an empty Stop.
fn bind_playback_user(
    target: &mut PlaybackTarget,
    kind: PlaybackReportKind,
    user: Option<Uuid>,
    inherit: bool,
) -> AppResult<Option<Uuid>> {
    if kind == PlaybackReportKind::Start {
        target.cached = target
            .cached
            .take()
            .filter(|active| active.playback_user() == user && !active.clock.completed());
        if target.cached.is_none() {
            target.binding = SessionBinding::Unbound;
        }
        return Ok(user);
    }
    match &target.cached {
        None => Ok(user),
        Some(active) if inherit || active.playback_user() == user => Ok(active.playback_user()),
        Some(_) => Err(AppError::NotFound("Playback session not found".into())),
    }
}

fn should_refresh_missing_duration(
    runtime: &PlaybackRuntimeSnapshot,
    kind: PlaybackReportKind,
    report: &PlaybackProgressInfo,
) -> bool {
    runtime.run_time_ticks.is_none()
        && !runtime.clock.completed()
        && match kind {
            PlaybackReportKind::Stop => true,
            PlaybackReportKind::Progress | PlaybackReportKind::Completion => {
                report.position_ticks.is_some_and(|ticks| ticks > 0)
                    || report.played_to_completion == Some(true)
            }
            PlaybackReportKind::Start => false,
        }
}

/// Refreshing the physical version never resets instance-level state such
/// as completion delivery or the last resume point.
async fn resolve_runtime(
    state: &PlaybackService,
    user_id: Option<Uuid>,
    target: PlaybackTarget,
    kind: PlaybackReportKind,
    report: &PlaybackProgressInfo,
    reauthorize: bool,
) -> AppResult<(PlaybackRuntimeSnapshot, Option<MediaItemRow>)> {
    let PlaybackTarget {
        item_id, cached, ..
    } = target;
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
    let resolved = if !reuse {
        let item = match user_id {
            Some(user) => Some(
                require_item_with_permissions(state.catalog_access(), user, item_id)
                    .await?
                    .0,
            ),
            None => {
                items::get_by_id_projected(&state.db, item_id, items::MediaItemFields::PLAYBACK)
                    .await?
            }
        };
        let item = match item {
            Some(row) => Some(resolve_report_source(&state.db, row, source).await?),
            None => None,
        };
        runtime.item_id = item_id;
        runtime.resolved_item_id = item.as_ref().map_or(item_id, |row| row.id);
        runtime.content_id = item.as_ref().map(|row| row.content_id);
        runtime.series_id = item.as_ref().and_then(|row| row.series_id);
        runtime.run_time_ticks = item
            .as_ref()
            .and_then(|row| row.run_time_ticks)
            .filter(|&ticks| ticks > 0);
        runtime.library_id = item.as_ref().map(|row| row.library_id);
        runtime.item_path = item
            .as_ref()
            .and_then(|row| row.play_path())
            .and_then(crate::clouddrive::local_media_path)
            .map(str::to_owned);
        runtime.media_source_id = source.map(str::to_owned);
        runtime.last_audio_stream_index = None;
        runtime.last_subtitle_stream_index = None;
        item
    } else {
        let resolved = if reauthorize && let Some(user_id) = user_id {
            Some(
                require_item_with_permissions(state.catalog_access(), user_id, item_id)
                    .await?
                    .0,
            )
        } else {
            None
        };
        if should_refresh_missing_duration(&runtime, kind, report) {
            let refreshed = if resolved
                .as_ref()
                .is_some_and(|row| row.id == runtime.resolved_item_id)
            {
                resolved.as_ref().and_then(|row| row.run_time_ticks)
            } else {
                items::get_by_id_projected(
                    &state.db,
                    runtime.resolved_item_id,
                    items::MediaItemFields::ACCESS,
                )
                .await?
                .and_then(|row| row.run_time_ticks)
            };
            runtime.run_time_ticks = refreshed.filter(|&ticks| ticks > 0);
        }
        resolved
    };
    runtime.play_session_id = runtime
        .play_session_id
        .or_else(|| report.play_session_id.clone());
    Ok((runtime, resolved))
}
