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
    access::{AccessService, require_item_access},
    resource_ids::parse_media_id,
};
use emby_db::repo::playstate::{self, HistoryWrite, NowPlaying, ReportWrite};
use emby_dto::session::PlaybackProgressInfo;
use emby_playback::{
    HeartbeatPositions, PauseTransition, PlaybackChange, PlaybackEvent, PlaybackRuntimeSnapshot,
    PlaybackTarget, ReportedHeartbeat,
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
    playback_progress_tx: tokio::sync::mpsc::Sender<PlaybackProgressUpdate>,
    playback: Arc<PlaybackRuntime>,
    sessions: Arc<SessionUpdates>,
    transcode_manager: Arc<emby_media::transcode::TranscodeManager>,
    clouddrive: Arc<emby_clouddrive::CloudDriveService>,
}

pub struct PlaybackCaller {
    pub user_id: Uuid,
    pub session_id: String,
    pub device_id: String,
    pub client_name: Option<String>,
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
    pub occurred_at: DateTime<Utc>,
    pub playback_user: Option<Uuid>,
    pub inherit: bool,
}

struct PendingCapabilities {
    value: serde_json::Value,
    _guard: tokio::sync::OwnedMutexGuard<()>,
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
            playback_progress_tx: self.playback_progress_tx.clone(),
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

    pub fn ping(&self, session_id: String, play_session_id: String) {
        let occurred_at = Utc::now();
        self.events
            .emit_playback_reporting(PlaybackReportingEvent::Ping {
                session_id,
                play_session_id,
                first_occurred_at: occurred_at,
                occurred_at,
            });
    }

    pub async fn report(self, auth: PlaybackCaller, mut input: PlaybackReport) -> AppResult<()> {
        let kind = match (input.kind, input.report.played_to_completion) {
            (PlaybackReportKind::Progress, Some(true)) => PlaybackReportKind::Completion,
            (kind, _) => kind,
        };
        input.kind = kind;
        if kind == PlaybackReportKind::Start && !input.legacy {
            input.report.position_ticks.get_or_insert(0);
        }
        let guard = self
            .playback
            .lifecycle_lock(&auth.session_id)
            .lock_owned()
            .await;
        let Some(mut target) = self.playback.target(
            &auth.session_id,
            kind,
            input.item_id,
            input.report.play_session_id.as_deref(),
        ) else {
            return Ok(());
        };
        let user = bind_playback_user(&mut target, kind, input.playback_user, input.inherit)?;
        let starting = target.cached.is_none();
        let reauthorize = input.legacy
            || kind == PlaybackReportKind::Start
            || (kind == PlaybackReportKind::Stop && input.item_id.is_some());
        let runtime = resolve_runtime(&self, user, target, &input.report, reauthorize).await?;
        let action = self.plan(&auth, &input, &runtime, starting).await?;
        let capabilities = self.stage_player_update(&auth.session_id, &input).await?;
        // A time update only publishes in memory. Once a durable change can
        // begin, keep its session guard even if the HTTP future is cancelled.
        let durable = action.writes() || capabilities.is_some();
        let jobs = self.jobs.clone();
        let work = async move {
            let _guard = guard;
            self.apply(auth, input, runtime, action, capabilities).await
        };
        if durable {
            jobs.run_owned(work).await
        } else {
            work.await
        }
    }

    async fn apply(
        &self,
        auth: PlaybackCaller,
        input: PlaybackReport,
        mut runtime: PlaybackRuntimeSnapshot,
        action: Action,
        capabilities: Option<PendingCapabilities>,
    ) -> AppResult<()> {
        let id = &auth.session_id;
        let history = action.history(&runtime, &input);
        let writes_history = history.is_some();
        let activity = match (runtime.playback_user(), input.kind) {
            (Some(user_id), PlaybackReportKind::Start | PlaybackReportKind::Stop) => {
                crate::activity::ActivityLog::new(&self.db, &self.runtime_config)
                    .prepare_playback_activity(
                        id,
                        auth.client_name.as_deref(),
                        user_id,
                        runtime.item_id,
                        input.kind == PlaybackReportKind::Start,
                    )
                    .await?
            }
            _ => None,
        };
        let mut changed = false;
        if action.writes() || capabilities.is_some() {
            let written = playstate::commit_report(
                &self.db,
                ReportWrite {
                    session_id: id,
                    item_id: runtime.item_id,
                    now_playing: action
                        .now_playing(capabilities.as_ref().map(|pending| &pending.value)),
                    history,
                    activity,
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
        }
        if action.replaces_progress() {
            self.playback.supersede_progress(id);
        }
        if writes_history && let Some(user) = runtime.playback_user() {
            self.media_cache
                .invalidate_user_media_read_cache(user)
                .await;
        }
        let before = (
            runtime.last_audio_stream_index,
            runtime.last_subtitle_stream_index,
        );
        if let Some(user) = runtime.playback_user() {
            tracks::maybe_remember_track_selections(self, user, &mut runtime, &input.report).await;
        }
        changed |= before
            != (
                runtime.last_audio_stream_index,
                runtime.last_subtitle_stream_index,
            );
        self.publish(&auth, input, runtime, action, changed).await;
        Ok(())
    }

    // Control commands and reports update distinct fields of the same JSON.
    // Hand the per-session guard to the commit owner only for a changed document.
    async fn stage_player_update(
        &self,
        id: &str,
        input: &PlaybackReport,
    ) -> AppResult<Option<PendingCapabilities>> {
        let Some(update) = PlayerUpdate::from_report(&input.report, input.kind) else {
            return Ok(None);
        };
        let guard = self.sessions.session_runtime_lock(id).lock_owned().await;
        let Some(previous) = self.capabilities(id).await? else {
            return Ok(None);
        };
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
        let Some(row) = emby_db::repo::sessions::get_by_id(&self.db, id).await? else {
            return Ok(None);
        };
        let value = Arc::new(row.capabilities);
        self.sessions.cache_session_capabilities(id, value.clone());
        Ok(Some(value))
    }
}

async fn resolve_playback_media_item(
    state: &PlaybackService,
    playback_user: Option<Uuid>,
    item_id: i64,
    media_source_id: Option<&str>,
) -> AppResult<Option<emby_db::models::MediaItemRow>> {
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
        return Ok(user);
    }
    match &target.cached {
        None => Ok(user),
        Some(active) if inherit || active.playback_user() == user => Ok(active.playback_user()),
        Some(_) => Err(AppError::NotFound("Playback session not found".into())),
    }
}

/// Refreshing the physical version never resets instance-level state such
/// as completion delivery or the last resume point.
async fn resolve_runtime(
    state: &PlaybackService,
    user_id: Option<Uuid>,
    target: PlaybackTarget,
    report: &PlaybackProgressInfo,
    reauthorize: bool,
) -> AppResult<PlaybackRuntimeSnapshot> {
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
            .and_then(crate::clouddrive::local_media_path)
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
