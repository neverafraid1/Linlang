//! Decide what this observation may replace before any state is changed.
use super::*;
use serde_json::Value;

/// Transport-level stream slot liveness, deliberately independent from
/// watch-completion / scrobble state (`PlaybackChange::Stopped`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum TransportLiveness {
    KeepAlive,
    Stopped,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Action {
    Start {
        position: Option<i64>,
    },
    Progress {
        positions: HeartbeatPositions,
        active: bool,
        fresh_start: bool,
        starting: bool,
        replace: bool,
        store: bool,
        completed: bool,
    },
    Stop {
        position: Option<i64>,
        reported_at: DateTime<Utc>,
        completed: bool,
        store: bool,
    },
}

impl PlaybackService {
    pub(super) async fn plan(
        &self,
        auth: &PlaybackCaller,
        input: &PlaybackReport,
        runtime: &PlaybackRuntimeSnapshot,
        binding: SessionBinding,
    ) -> AppResult<Action> {
        let report = &input.report;
        match input.kind {
            PlaybackReportKind::Start => Ok(Action::Start {
                position: report.position_ticks,
            }),
            PlaybackReportKind::Stop => Ok(stop(runtime, report, input.occurred_at)),
            PlaybackReportKind::Progress | PlaybackReportKind::Completion => {
                let session = if runtime.clock.needs_now_playing(report.position_ticks) {
                    emby_db::repo::sessions::now_playing_position(&self.db, &auth.session_id)
                        .await?
                } else {
                    None
                };
                let positions =
                    runtime
                        .clock
                        .positions(report.position_ticks, runtime.item_id, session);

                Ok(progress(
                    positions,
                    runtime,
                    report,
                    binding,
                    input.legacy,
                    auth.user_id,
                    auth.has_persisted_session(),
                ))
            }
        }
    }
}

/// A retry may carry a pause, seek or track change. Reuse the ordinary
/// heartbeat path without treating the same opening position as a new seek.
pub(super) fn normalize_start(
    runtime: &PlaybackRuntimeSnapshot,
    report: &mut PlaybackProgressInfo,
    legacy: bool,
) -> PlaybackReportKind {
    if is_repeated_start(runtime, report) {
        if report.position_ticks
            == runtime
                .clock
                .positions(None, runtime.item_id, None)
                .effective
        {
            report.position_ticks = None;
        }
        return PlaybackReportKind::Progress;
    }
    if !legacy {
        report.position_ticks.get_or_insert(0);
    }
    PlaybackReportKind::Start
}

fn is_repeated_start(runtime: &PlaybackRuntimeSnapshot, report: &PlaybackProgressInfo) -> bool {
    let (Some(file), Some(previous), Some(id)) = (
        runtime.started_version,
        runtime.play_session_id.as_deref(),
        report.play_session_id.as_deref(),
    ) else {
        return false;
    };
    !id.trim().is_empty()
        && same_playback_start(file, Some(previous), runtime.resolved_item_id, Some(id))
}

fn progress(
    mut positions: HeartbeatPositions,
    runtime: &PlaybackRuntimeSnapshot,
    report: &PlaybackProgressInfo,
    binding: SessionBinding,
    legacy: bool,
    caller: Uuid,
    has_persisted_session: bool,
) -> Action {
    let fresh_start = binding == SessionBinding::Unbound;
    let starting = binding != SessionBinding::Fresh;
    let active = !runtime.clock.completed();
    // A fallback preserves NowPlaying, but cannot advance the timestamp of
    // a resume point or independently indicate completion.
    let pos = positions.reported.unwrap_or(0);
    let completed = active
        && playstate::is_played_to_completion(
            pos,
            runtime.run_time_ticks,
            report.played_to_completion,
        );
    // A stationary paused player only confirms liveness. Keep the original
    // observation time and any pending resume write, including on legacy clients.
    let stationary = !completed
        && runtime.clock.paused()
        && effective_is_paused(report) != Some(false)
        && positions.reported.is_some()
        && positions.reported
            == runtime
                .clock
                .positions(None, runtime.item_id, None)
                .effective;
    if stationary {
        positions.reported = None;
    }
    // The batch writer requires a persisted `sessions` row whose `user_id`
    // matches the playback user. Delegated reports, legacy reports, and
    // sessionless API keys (`device_id == "unknown"`) persist directly.
    let direct = !stationary
        && (legacy || (pos > 0 && (runtime.user_id != caller || !has_persisted_session)));
    // Publish the paused position with the same UPDATE that changes IsPaused.
    // Repeated heartbeats in an unchanged player state remain deferred.
    let pause_changed = positions.effective.is_some()
        && effective_is_paused(report).is_some_and(|paused| paused != runtime.clock.paused());

    Action::Progress {
        positions,
        active,
        fresh_start,
        starting,
        completed,
        replace: (active && (direct || pause_changed)) || starting,
        store: active && (completed || (direct && positions.reported.is_some())),
    }
}

fn stop(
    runtime: &PlaybackRuntimeSnapshot,
    report: &PlaybackProgressInfo,
    occurred_at: DateTime<Utc>,
) -> Action {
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
        || playstate::is_played_to_completion(
            report.position_ticks.unwrap_or(0),
            runtime.run_time_ticks,
            report.played_to_completion,
        );
    // A near-end Start without a subsequent position is not evidence of
    // completion. The repository also applies the threshold on every write.
    let inferred_only = report.position_ticks.is_none()
        && !played_to_completion
        && playstate::is_played_to_completion(
            position_ticks.unwrap_or(0),
            runtime.run_time_ticks,
            None,
        );

    Action::Stop {
        position: position_ticks,
        reported_at,
        completed: played_to_completion,
        store: !runtime.clock.completed() && !inferred_only,
    }
}

impl Action {
    /// Transport liveness is driven solely by `Start`/`Progress`/`Stop`:
    /// crossing the 90% completion threshold or reporting `PlayedToCompletion`
    /// on `Progress` marks watch history complete while keeping the stream
    /// slot alive until the player sends `Stop` (or disconnects).
    pub(super) fn transport_liveness(self) -> TransportLiveness {
        match self {
            Self::Start { .. } | Self::Progress { .. } => TransportLiveness::KeepAlive,
            Self::Stop { .. } => TransportLiveness::Stopped,
        }
    }

    pub(super) fn writes(self) -> bool {
        !matches!(
            self,
            Self::Progress {
                replace: false,
                store: false,
                ..
            }
        )
    }

    pub(super) fn replaces_progress(self) -> bool {
        match self {
            Self::Start { .. } => true,
            Self::Stop { .. } => false,
            // A pause without a position (or a stationary paused Stale rebind)
            // displays the previous observation. Keep any queued seek pending
            // for the resume writer unless this is a fresh unbound start,
            // completion, or a durable replacement carrying a new position.
            Self::Progress {
                positions,
                active,
                fresh_start,
                replace,
                completed,
                ..
            } => fresh_start || completed || (active && replace && positions.reported.is_some()),
        }
    }

    pub(super) fn history(
        self,
        runtime: &PlaybackRuntimeSnapshot,
        input: &PlaybackReport,
    ) -> Option<HistoryWrite> {
        let user_id = runtime.playback_user()?;
        let (position, at) = match self {
            Self::Start { .. } => {
                return Some(HistoryWrite::Start {
                    user_id,
                    at: input.occurred_at,
                });
            }
            Self::Stop {
                position,
                reported_at,
                store: true,
                ..
            } => (position, reported_at),
            Self::Progress {
                positions,
                store: true,
                ..
            } => (positions.effective, input.occurred_at),
            _ => return None,
        };
        Some(HistoryWrite::Progress {
            user_id,
            version_id: runtime.resolved_item_id,
            position: position.unwrap_or(0),
            duration: runtime.run_time_ticks,
            completed: input.report.played_to_completion,
            at,
        })
    }

    pub(super) fn now_playing(self, capabilities: Option<&Value>) -> NowPlaying<'_> {
        match self {
            Self::Start { position } => NowPlaying::Start {
                position,
                capabilities,
            },
            Self::Progress {
                replace, positions, ..
            } => NowPlaying::Progress {
                replace: replace.then_some(positions.effective),
                capabilities,
            },
            Self::Stop { .. } => NowPlaying::Stop { capabilities },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pause_publishes_position_without_dropping_an_omitted_seek() {
        let mut runtime = PlaybackRuntimeSnapshot::default();
        let paused = PlaybackProgressInfo {
            is_paused: Some(true),
            ..Default::default()
        };
        let now = DateTime::UNIX_EPOCH;
        runtime.clock.start(Some(120), false, now);
        for ticks in [None, Some(0), Some(200)] {
            let positions = runtime.clock.positions(ticks, 1, None);
            let action = progress(
                positions,
                &runtime,
                &paused,
                SessionBinding::Fresh,
                false,
                runtime.user_id,
                true,
            );
            assert!(action.writes());
            assert_eq!(action.replaces_progress(), ticks.is_some());
        }
        let positions = runtime.clock.positions(Some(200), 1, None);
        assert_eq!(
            runtime.clock.progress(positions, Some(true), now),
            Some(PauseTransition::Paused)
        );
        for legacy in [false, true] {
            let repeat = progress(
                positions,
                &runtime,
                &paused,
                SessionBinding::Fresh,
                legacy,
                runtime.user_id,
                true,
            );
            assert!(!repeat.writes() && !repeat.replaces_progress());
            assert!(matches!(
                repeat,
                Action::Progress {
                    positions: HeartbeatPositions {
                        reported: None,
                        effective: Some(200)
                    },
                    ..
                }
            ));
        }
    }

    #[test]
    fn repeated_start_forwards_pause_without_completing_from_the_opening_seek() {
        let mut runtime = PlaybackRuntimeSnapshot {
            started_version: Some(17),
            resolved_item_id: 17,
            play_session_id: Some("active".into()),
            run_time_ticks: Some(24_000_000_000),
            ..Default::default()
        };
        let mut report = PlaybackProgressInfo {
            play_session_id: runtime.play_session_id.clone(),
            position_ticks: Some(23_000_000_000),
            is_paused: Some(true),
            ..Default::default()
        };
        runtime
            .clock
            .start(report.position_ticks, false, DateTime::UNIX_EPOCH);
        assert_eq!(
            normalize_start(&runtime, &mut report, false),
            PlaybackReportKind::Progress
        );
        let positions = runtime.clock.positions(report.position_ticks, 17, None);
        assert_eq!(positions.reported, None);
        assert_eq!(positions.effective, Some(23_000_000_000));
        assert!(matches!(
            progress(
                positions,
                &runtime,
                &report,
                SessionBinding::Fresh,
                false,
                runtime.user_id,
                true,
            ),
            Action::Progress {
                completed: false,
                replace: true,
                store: false,
                ..
            }
        ));
        assert_eq!(
            runtime.clock.progress(
                positions,
                effective_is_paused(&report),
                DateTime::UNIX_EPOCH
            ),
            Some(PauseTransition::Paused)
        );
        report.position_ticks = Some(1_000_000_000);
        assert_eq!(
            normalize_start(&runtime, &mut report, false),
            PlaybackReportKind::Progress
        );
        assert_eq!(report.position_ticks, Some(1_000_000_000));
    }

    #[test]
    fn only_an_explicit_repeat_of_a_recorded_file_is_the_same_start() {
        let mut runtime = PlaybackRuntimeSnapshot {
            resolved_item_id: 17,
            play_session_id: Some("active".into()),
            ..Default::default()
        };
        let report = |id: Option<&str>| PlaybackProgressInfo {
            play_session_id: id.map(str::to_owned),
            ..Default::default()
        };
        // A progress-only session may receive its first Start later.
        assert!(!is_repeated_start(&runtime, &report(Some("active"))));
        runtime.started_version = Some(17);
        assert!(is_repeated_start(&runtime, &report(Some("active"))));
        for id in [None, Some(""), Some("new")] {
            assert!(!is_repeated_start(&runtime, &report(id)));
        }
        runtime.resolved_item_id = 18;
        assert!(!is_repeated_start(&runtime, &report(Some("active"))));
    }

    #[test]
    fn ordinary_ticks_are_deferred_but_delegation_restart_and_completion_are_durable() {
        let runtime = PlaybackRuntimeSnapshot {
            user_id: Uuid::new_v4(),
            run_time_ticks: Some(24_000_000_000),
            ..Default::default()
        };
        let input = PlaybackProgressInfo::default();
        let position = runtime.clock.positions(Some(900_000_000), 1, None);
        let plan = |binding, legacy, caller, persisted| {
            progress(
                position, &runtime, &input, binding, legacy, caller, persisted,
            )
        };
        assert!(!plan(SessionBinding::Fresh, false, runtime.user_id, true).writes());
        for (binding, legacy, caller, persisted) in [
            (SessionBinding::Unbound, false, runtime.user_id, true),
            (SessionBinding::Fresh, true, runtime.user_id, true),
            (SessionBinding::Fresh, false, Uuid::new_v4(), true),
            (SessionBinding::Fresh, false, runtime.user_id, false),
        ] {
            let action = plan(binding, legacy, caller, persisted);
            assert!(action.writes() && action.replaces_progress());
        }
        let ending = runtime.clock.positions(Some(23_900_000_000), 1, None);
        let final_tick = progress(
            ending,
            &runtime,
            &input,
            SessionBinding::Fresh,
            false,
            runtime.user_id,
            true,
        );
        assert!(matches!(
            final_tick,
            Action::Progress {
                completed: true,
                store: true,
                ..
            }
        ));
        assert!(final_tick.replaces_progress());
    }

    #[test]
    fn stop_reuses_the_original_seek_time_until_a_manual_edit() {
        let at = DateTime::UNIX_EPOCH;
        let later = at + chrono::Duration::seconds(9);
        let mut runtime = PlaybackRuntimeSnapshot::default();
        let input = PlaybackProgressInfo::default();
        runtime.clock.start(Some(810_000_000), false, at);
        assert_eq!(
            stop(&runtime, &input, later),
            Action::Stop {
                position: Some(810_000_000),
                reported_at: at,
                completed: false,
                store: true
            }
        );
        runtime.clock.reset();
        assert!(matches!(
            stop(&runtime, &input, later),
            Action::Stop { position: None, .. }
        ));
    }
}
