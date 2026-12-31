//! Publish an accepted observation only after all synchronous writes commit.
use super::*;
use emby_core::webhook::{PlaybackWebhookKind as Kind, WebhookEvent};

#[derive(Default)]
struct Publication {
    changed: bool,
    webhook: Option<(Kind, Option<i64>, bool)>,
    observation: Option<PlaybackChange>,
}

impl PlaybackService {
    fn publish_start(
        &self,
        id: &str,
        input: &PlaybackReport,
        runtime: &mut PlaybackRuntimeSnapshot,
        position: Option<i64>,
    ) -> Publication {
        let paused = effective_is_paused(&input.report);
        let at = input.occurred_at;
        runtime.started_version = input
            .report
            .play_session_id
            .as_ref()
            .map(|_| runtime.resolved_item_id);
        runtime.clock.reset();
        runtime.clock.start(position, paused.unwrap_or(false), at);
        let webhook = Some((Kind::Start, position, false));
        let observation = Some(PlaybackChange::Started {
            position,
            paused: runtime.clock.paused(),
        });
        trigger_clouddrive_prefetch_start(
            self,
            id,
            input.report.play_session_id.clone(),
            runtime.item_path.clone(),
        );

        Publication {
            changed: true,
            webhook,
            observation,
        }
    }

    fn publish_progress(
        &self,
        auth: &PlaybackCaller,
        input: &PlaybackReport,
        runtime: &mut PlaybackRuntimeSnapshot,
        action: Action,
    ) -> Publication {
        let Action::Progress {
            positions,
            starting,
            completed,
            store,
            replace,
            ..
        } = action
        else {
            unreachable!("progress transition requires progress action");
        };
        if runtime.clock.completed() {
            return Publication {
                changed: starting,
                ..Default::default()
            };
        }
        let id = &auth.session_id;
        let at = input.occurred_at;
        let paused = effective_is_paused(&input.report);
        let mut webhook = None;
        let pos = positions.reported.unwrap_or(0);
        if !store && pos > 0 {
            let update = Arc::new(emby_playback::progress::PlaybackProgress {
                write: self.playback.progress_write(&auth.session_id),
                session_written: replace,
                session_id: auth.session_id.clone(),
                user_id: runtime.user_id,
                item_id: runtime.item_id,
                version_id: runtime.resolved_item_id,
                position_ticks: pos,
                run_time_ticks: runtime.run_time_ticks,
                played_to_completion: input.report.played_to_completion,
                reported_at: at,
            });
            runtime.pending_position = Arc::downgrade(&update);
            queue_progress(self, update);
        }
        let transition = runtime.clock.progress(positions, paused, at);
        if let Some(pause) = transition {
            let kind = match pause {
                PauseTransition::Paused => Kind::Pause,
                PauseTransition::Unpaused => Kind::Unpause,
            };
            webhook = Some((
                kind,
                positions.effective,
                input.report.played_to_completion.unwrap_or(false),
            ));
        }
        let observation = Some(if completed {
            runtime.clock.complete();
            PlaybackChange::Stopped {
                position: positions.effective,
                completed: true,
            }
        } else {
            PlaybackChange::Heartbeat {
                positions,
                transition,
                paused: runtime.clock.paused(),
                starting,
            }
        });
        trigger_clouddrive_prefetch_progress(
            self,
            id,
            runtime.play_session_id.clone(),
            runtime.item_path.clone(),
            pos,
            runtime.run_time_ticks,
        );

        Publication {
            changed: starting || transition.is_some() || completed,
            webhook,
            observation,
        }
    }

    fn publish_stop(
        &self,
        id: &str,
        received_at: tokio::time::Instant,
        runtime: &PlaybackRuntimeSnapshot,
        position: Option<i64>,
        completed: bool,
    ) -> Publication {
        self.playback.finish_report(
            id,
            runtime.item_id,
            runtime.play_session_id.clone(),
            received_at,
        );

        Publication {
            changed: true,
            webhook: Some((Kind::Stop, position, completed)),
            observation: (!runtime.clock.completed()).then_some(PlaybackChange::Stopped {
                position,
                completed,
            }),
        }
    }

    pub(super) fn publish(
        &self,
        auth: &PlaybackCaller,
        input: PlaybackReport,
        mut runtime: PlaybackRuntimeSnapshot,
        action: Action,
        flags: PublishFlags,
    ) {
        let id = &auth.session_id;
        let at = input.occurred_at;
        let received_at = input.received_at;
        let paused = effective_is_paused(&input.report);
        let Publication {
            changed,
            webhook,
            observation,
        } = match action {
            Action::Start { position } => self.publish_start(id, &input, &mut runtime, position),
            Action::Progress { .. } => self.publish_progress(auth, &input, &mut runtime, action),
            Action::Stop {
                position,
                completed,
                ..
            } => self.publish_stop(id, received_at, &runtime, position, completed),
        };
        if action.transport_liveness() == plan::TransportLiveness::KeepAlive {
            self.streams.report(
                auth.user_id,
                id,
                Some((runtime.item_id, runtime.resolved_item_id)),
                runtime.play_session_id.as_deref(),
                false,
            );
        }
        if let Some((kind, position_ticks, played_to_completion)) = webhook {
            self.events.emit_webhook(WebhookEvent::Playback {
                kind,
                user_id: runtime.playback_user(),
                item_id: runtime.resolved_item_id,
                library_id: runtime.library_id,
                session_id: id.clone(),
                device_id: auth.device_id.clone(),
                position_ticks,
                played_to_completion,
                play_session_id: runtime.play_session_id.clone(),
                media_source_id: runtime.media_source_id.clone(),
            });
        }
        if let Some(user_id) = runtime.playback_user() {
            if let Some(change) = observation {
                self.events.observe_playback(PlaybackEvent {
                    session_id: id,
                    play_session_id: runtime.play_session_id.as_deref(),
                    user_id,
                    item_id: runtime.resolved_item_id,
                    library_id: runtime.library_id,
                    run_time_ticks: runtime.run_time_ticks,
                    occurred_at: at,
                    playback_rate: input.report.playback_rate,
                    change,
                });
            }
            self.report_event(auth, input, &mut runtime, user_id, paused);
        }
        if !matches!(action, Action::Stop { .. }) {
            self.playback
                .activate_report(id, runtime, received_at, flags.rebound_db);
        }
        if flags.changed || changed {
            self.sessions.invalidate();
        }
    }

    fn report_event(
        &self,
        auth: &PlaybackCaller,
        input: PlaybackReport,
        runtime: &mut PlaybackRuntimeSnapshot,
        user_id: Uuid,
        paused: Option<bool>,
    ) {
        let PlaybackReport {
            kind,
            report,
            client,
            occurred_at,
            ..
        } = input;
        let item_id = runtime.resolved_item_id;
        let play_session_id = runtime.play_session_id.clone();
        let play_method = || {
            resolve_reporting_play_method(
                self,
                report.play_method.as_ref(),
                play_session_id.as_deref(),
                auth.stream_owner_device_id(),
                Some(item_id),
            )
        };
        let event = match kind {
            PlaybackReportKind::Start => {
                let play_method = play_method();
                runtime.reported_heartbeat = Some(ReportedHeartbeat {
                    item_id,
                    play_session_id: play_session_id.clone(),
                    paused: Some(runtime.clock.paused()),
                    method: play_method.clone(),
                    last_reported_at: occurred_at,
                });
                PlaybackReportingEvent::Start {
                    session_id: auth.session_id.clone(),
                    user_id,
                    logical_item_id: runtime.item_id,
                    item_id,
                    play_session_id,
                    play_method,
                    is_paused: paused,
                    client_name: auth.client_name.clone(),
                    device_id: auth.device_id.clone(),
                    device_name: client.device_name,
                    remote_address: client.remote_ip,
                    occurred_at,
                }
            }
            PlaybackReportKind::Progress | PlaybackReportKind::Completion => {
                let (delta_paused, delta_play_method) =
                    next_progress_heartbeat_deltas(runtime, paused, play_method(), occurred_at);
                PlaybackReportingEvent::Progress {
                    session_id: auth.session_id.clone(),
                    user_id,
                    logical_item_id: Some(runtime.item_id),
                    item_id: Some(item_id),
                    first_occurred_at: occurred_at,
                    play_session_id,
                    play_method: delta_play_method,
                    is_paused: delta_paused,
                    client_name: auth.client_name.clone(),
                    device_id: auth.device_id.clone(),
                    device_name: client.device_name,
                    remote_address: client.remote_ip,
                    occurred_at,
                }
            }
            PlaybackReportKind::Stop => PlaybackReportingEvent::Stop {
                session_id: auth.session_id.clone(),
                user_id,
                logical_item_id: Some(runtime.item_id),
                item_id: Some(item_id),
                play_session_id,
                occurred_at,
            },
        };
        if matches!(event, PlaybackReportingEvent::Progress { .. }) {
            if let (Some(queue), Some(last)) = (&self.reporting_queue, &runtime.reported_heartbeat)
            {
                queue.enqueue_progress(
                    event,
                    last.paused.unwrap_or(runtime.clock.paused()),
                    last.method.clone(),
                );
            }
        } else {
            self.events.emit_playback_reporting(event);
        }
    }
}
pub(super) fn compute_heartbeat_deltas(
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

pub(super) fn next_progress_heartbeat_deltas(
    runtime: &mut PlaybackRuntimeSnapshot,
    paused: Option<bool>,
    method: Option<String>,
    occurred_at: DateTime<Utc>,
) -> (Option<bool>, Option<String>) {
    let stale_timeout =
        chrono::Duration::seconds(emby_core::playback_reporting::STALE_PLAYBACK_TIMEOUT_SECS);
    if let Some(last) = &mut runtime.reported_heartbeat
        && last.item_id == runtime.resolved_item_id
        && last.play_session_id == runtime.play_session_id
    {
        let idle_expired =
            occurred_at.signed_duration_since(last.last_reported_at) >= stale_timeout;
        last.last_reported_at = occurred_at;
        if idle_expired {
            let effective_paused = paused.or(last.paused).unwrap_or(runtime.clock.paused());
            let effective_method = method.or_else(|| last.method.clone());
            last.paused = Some(effective_paused);
            last.method = effective_method.clone();
            return (Some(effective_paused), effective_method);
        }
        return compute_heartbeat_deltas(&mut last.paused, &mut last.method, paused, method);
    }
    runtime.reported_heartbeat = Some(ReportedHeartbeat {
        item_id: runtime.resolved_item_id,
        play_session_id: runtime.play_session_id.clone(),
        paused: Some(paused.unwrap_or(runtime.clock.paused())),
        method: method.clone(),
        last_reported_at: occurred_at,
    });
    (paused, method)
}

fn resolve_reporting_play_method(
    state: &PlaybackService,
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

fn queue_progress(state: &PlaybackService, update: PlaybackProgressUpdate) {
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

fn trigger_clouddrive_prefetch_start(
    state: &PlaybackService,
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
    state: &PlaybackService,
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
