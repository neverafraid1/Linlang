//! Decide what this observation may replace before any state is changed.
use super::*;
use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Action {
    Start {
        position: Option<i64>,
    },
    Progress {
        positions: HeartbeatPositions,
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
        starting: bool,
    ) -> AppResult<Action> {
        let report = &input.report;
        match input.kind {
            PlaybackReportKind::Start => Ok(Action::Start {
                position: report.position_ticks,
            }),
            PlaybackReportKind::Stop => Ok(stop(runtime, report, input.occurred_at)),
            PlaybackReportKind::Progress | PlaybackReportKind::Completion => {
                let session = if runtime.clock.needs_now_playing(report.position_ticks) {
                    emby_db::repo::sessions::get_by_id(&self.db, &auth.session_id)
                        .await?
                        .map(|row| (row.now_playing_item_id, row.now_playing_position_ticks))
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
                    starting,
                    input.legacy,
                    auth.user_id,
                ))
            }
        }
    }
}

fn progress(
    positions: HeartbeatPositions,
    runtime: &PlaybackRuntimeSnapshot,
    report: &PlaybackProgressInfo,
    starting: bool,
    legacy: bool,
    caller: Uuid,
) -> Action {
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
    // The batch writer requires sessions.user_id to match the playback user.
    // Delegated reports must persist directly, just like legacy reports.
    let direct = legacy || (pos > 0 && runtime.user_id != caller);

    Action::Progress {
        positions,
        starting,
        completed,
        replace: active && (direct || starting),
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
        matches!(
            self,
            Self::Start { .. }
                | Self::Progress { replace: true, .. }
                | Self::Progress {
                    completed: true,
                    ..
                }
        )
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
    fn ordinary_ticks_are_deferred_but_delegation_restart_and_completion_are_durable() {
        let runtime = PlaybackRuntimeSnapshot {
            user_id: Uuid::new_v4(),
            run_time_ticks: Some(24_000_000_000),
            ..Default::default()
        };
        let input = PlaybackProgressInfo::default();
        let position = runtime.clock.positions(Some(900_000_000), 1, None);
        let plan =
            |start, legacy, caller| progress(position, &runtime, &input, start, legacy, caller);
        assert!(!plan(false, false, runtime.user_id).writes());
        for (start, legacy, caller) in [
            (true, false, runtime.user_id),
            (false, true, runtime.user_id),
            (false, false, Uuid::new_v4()),
        ] {
            let action = plan(start, legacy, caller);
            assert!(action.writes() && action.replaces_progress());
        }
        let ending = runtime.clock.positions(Some(23_900_000_000), 1, None);
        let final_tick = progress(ending, &runtime, &input, false, false, runtime.user_id);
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
