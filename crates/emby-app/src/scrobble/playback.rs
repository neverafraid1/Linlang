//! Each subscribed user has an independent, bounded progress throttle.
//! The playback clock never reads this state.
use chrono::{DateTime, Utc};
use emby_core::scrobble::{ScrobbleEvent, ScrobblePlaybackKind as Kind};
use emby_playback::{PauseTransition, PlaybackChange, PlaybackEvent};
use std::collections::HashMap;

const SEEK_THRESHOLD_TICKS: u64 = 30 * 10_000_000;
const KEEPALIVE: chrono::Duration = chrono::Duration::minutes(15);
const SESSION_LIMIT: usize = 256;

struct Sample {
    ticks: i64,
    at: DateTime<Utc>,
    sent_at: DateTime<Utc>,
    rate: f64,
    paused: bool,
}

impl Sample {
    fn due(&mut self, ticks: Option<i64>, at: DateTime<Utc>, rate: f64) -> bool {
        let expected = if self.paused {
            Some(self.ticks)
        } else {
            let elapsed = (at - self.at).num_milliseconds().max(0);
            let delta = (elapsed as f64 * self.rate * 10_000.0).round();
            // A projection outside the tick domain cannot rule out a seek.
            (delta < i64::MAX as f64)
                .then_some(delta as i64)
                .and_then(|d| self.ticks.checked_add(d))
        };
        // A speed change starts a new projection, not a new keepalive interval.
        if self.rate != rate {
            self.at = at;
            self.ticks = ticks.or(expected).unwrap_or(self.ticks).max(0);
            self.rate = rate;
        }
        ticks.is_some_and(|ticks| {
            expected.is_none_or(|projected| ticks.max(0).abs_diff(projected) > SEEK_THRESHOLD_TICKS)
                || at - self.sent_at >= KEEPALIVE
        })
    }
}

#[derive(Default)]
pub(crate) struct PlaybackObserver {
    sessions: HashMap<String, Sample>,
}

impl PlaybackObserver {
    fn remember(
        &mut self,
        id: &str,
        ticks: Option<i64>,
        at: DateTime<Utc>,
        paused: bool,
        rate: f64,
    ) {
        let sample = Sample {
            ticks: ticks.unwrap_or(0).max(0),
            at,
            sent_at: at,
            rate,
            paused,
        };
        if let Some(previous) = self.sessions.get_mut(id) {
            *previous = sample;
            return;
        }
        if self.sessions.len() >= SESSION_LIMIT
            && let Some(oldest) = self
                .sessions
                .iter()
                .min_by_key(|(_, sample)| sample.at)
                .map(|(key, _)| key.clone())
        {
            self.sessions.remove(&oldest);
        }
        self.sessions.insert(id.to_owned(), sample);
    }

    pub(crate) fn observe(&mut self, event: PlaybackEvent<'_>) -> Option<ScrobbleEvent> {
        let id = event.session_id;
        let at = event.occurred_at;
        let reported_rate = event
            .playback_rate
            .filter(|rate| rate.is_finite() && *rate > 0.0);
        let (kind, position_ticks, played_to_completion) = match event.change {
            PlaybackChange::Started { position, paused } => {
                self.remember(id, position, at, paused, reported_rate.unwrap_or(1.0));
                (Kind::Start, position, false)
            }
            PlaybackChange::Heartbeat {
                positions,
                transition,
                paused,
                starting,
            } => {
                if starting {
                    self.sessions.remove(id);
                }
                let rate =
                    reported_rate.unwrap_or_else(|| self.sessions.get(id).map_or(1.0, |s| s.rate));
                if let Some(transition) = transition {
                    let kind = match transition {
                        PauseTransition::Paused => Kind::Pause,
                        PauseTransition::Unpaused => Kind::Unpause,
                    };
                    self.remember(id, positions.effective, at, paused, rate);
                    (kind, positions.effective, false)
                } else {
                    let due = self
                        .sessions
                        .get_mut(id)
                        .map_or(starting, |s| s.due(positions.reported, at, rate));
                    if paused {
                        return None;
                    }
                    let ticks = positions.reported?;
                    if due || !self.sessions.contains_key(id) {
                        self.remember(id, Some(ticks), at, false, rate);
                    }
                    if !due {
                        return None;
                    }
                    (Kind::Progress, Some(ticks), false)
                }
            }
            PlaybackChange::Stopped {
                position,
                completed,
            } => {
                self.sessions.remove(id);
                (Kind::Stop, position, completed)
            }
        };
        Some(ScrobbleEvent::Playback {
            kind,
            user_id: event.user_id,
            item_id: event.item_id,
            library_id: event.library_id,
            session_id: id.to_owned(),
            play_session_id: event.play_session_id.map(str::to_owned),
            position_ticks,
            run_time_ticks: event.run_time_ticks,
            played_to_completion,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use emby_playback::PlaybackClock;

    fn event(at: i64, change: PlaybackChange) -> PlaybackEvent<'static> {
        PlaybackEvent {
            session_id: "session",
            play_session_id: Some("instance"),
            user_id: uuid::Uuid::nil(),
            item_id: 42,
            library_id: None,
            run_time_ticks: None,
            occurred_at: DateTime::UNIX_EPOCH + chrono::Duration::seconds(at),
            playback_rate: None,
            change,
        }
    }

    fn play(mut observer: Option<&mut PlaybackObserver>) -> PlaybackClock {
        let mut clock = PlaybackClock::default();
        let start = event(
            0,
            PlaybackChange::Started {
                position: Some(0),
                paused: false,
            },
        );
        clock.start(Some(0), false, start.occurred_at);
        if let Some(observer) = observer.as_deref_mut() {
            assert!(matches!(
                observer.observe(start),
                Some(ScrobbleEvent::Playback {
                    kind: Kind::Start,
                    ..
                })
            ));
        }
        for (second, position, paused, expected) in [
            (10, Some(10), None, None),
            (20, Some(300), None, Some(Kind::Progress)),
            (51, None, None, None),
            (86, None, Some(true), Some(Kind::Pause)),
            (120, None, None, None),
            (121, None, Some(false), Some(Kind::Unpause)),
            (161, Some(340), None, None),
            (1021, Some(1200), None, Some(Kind::Progress)),
            (1022, Some(5), None, Some(Kind::Progress)),
        ] {
            let at = DateTime::UNIX_EPOCH + chrono::Duration::seconds(second);
            let positions = clock.positions(position.map(|s: i64| s * 10_000_000), 42, None);
            let transition = clock.progress(positions, paused, at);
            if let Some(observer) = observer.as_deref_mut() {
                let change = PlaybackChange::Heartbeat {
                    positions,
                    transition,
                    paused: clock.paused(),
                    starting: false,
                };
                let result = observer.observe(event(second, change));
                let emitted = result.map(|ev| {
                    let ScrobbleEvent::Playback {
                        kind,
                        position_ticks,
                        ..
                    } = ev
                    else {
                        unreachable!()
                    };
                    assert_eq!(position_ticks, positions.effective);
                    kind
                });
                assert_eq!(emitted, expected, "second {second}");
            }
        }
        clock
    }

    #[test]
    fn variable_rates_preserve_real_seeks_and_the_keepalive_deadline() {
        let start_at = DateTime::UNIX_EPOCH;
        let mut sample = Sample {
            ticks: 0,
            at: start_at,
            sent_at: start_at,
            rate: 40.0,
            paused: false,
        };
        let next = start_at + chrono::Duration::seconds(1);
        assert!(!sample.due(Some(400_000_000), next, f64::MAX));
        assert!(sample.due(Some(i64::MAX), next + chrono::Duration::seconds(1), 1.0));

        let mut observer = PlaybackObserver::default();
        let mut start = event(
            0,
            PlaybackChange::Started {
                position: Some(0),
                paused: false,
            },
        );
        start.playback_rate = Some(2.0);
        assert!(observer.observe(start).is_some());
        let mut beat = |at, second: Option<i64>, rate| {
            let ticks = second.map(|second| second * 10_000_000);
            let mut heartbeat = event(
                at,
                PlaybackChange::Heartbeat {
                    positions: emby_playback::HeartbeatPositions {
                        reported: ticks,
                        effective: ticks,
                    },
                    transition: None,
                    paused: false,
                    starting: false,
                },
            );
            heartbeat.playback_rate = rate;
            observer.observe(heartbeat).is_some()
        };
        for at in (10..=600).step_by(10) {
            assert!(!beat(at, Some(2 * at), None));
        }
        assert!(!beat(610, None, Some(0.5)));
        assert!(!beat(710, Some(1270), None));
        assert!(!beat(810, Some(1320), Some(1.0)));
        assert!(beat(900, Some(1410), None));
        assert!(beat(901, Some(500), None));
        assert!(!beat(911, Some(510), None));
    }

    #[test]
    fn plugin_cannot_change_seeks_pause_resume_or_final_timestamp() {
        let mut observer = PlaybackObserver::default();
        let clock = play(Some(&mut observer));
        assert_eq!(clock, play(None));
        let Some(stop) = clock.stop_observation(
            None,
            false,
            DateTime::UNIX_EPOCH + chrono::Duration::hours(1),
        ) else {
            panic!("expected a final observation")
        };
        assert_eq!(stop.ticks, 50_000_000);
        assert_eq!(stop.observed_at.timestamp(), 1022);
        let stopped = event(
            3600,
            PlaybackChange::Stopped {
                position: Some(stop.ticks),
                completed: false,
            },
        );
        assert!(matches!(
            observer.observe(stopped),
            Some(ScrobbleEvent::Playback {
                kind: Kind::Stop,
                ..
            })
        ));
        assert!(observer.sessions.is_empty());
    }

    #[test]
    fn progress_only_instance_does_not_inherit_previous_throttle() {
        let mut observer = PlaybackObserver::default();
        observer.observe(event(
            0,
            PlaybackChange::Started {
                position: None,
                paused: true,
            },
        ));
        let mut clock = PlaybackClock::default();
        let positions = clock.positions(Some(1), 42, None);
        let transition = clock.progress(positions, None, DateTime::UNIX_EPOCH);
        let change = PlaybackChange::Heartbeat {
            positions,
            transition,
            paused: clock.paused(),
            starting: true,
        };
        assert!(matches!(
            observer.observe(event(1, change)),
            Some(ScrobbleEvent::Playback {
                kind: Kind::Progress,
                ..
            })
        ));
    }
}
