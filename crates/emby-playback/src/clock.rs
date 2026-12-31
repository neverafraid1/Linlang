//! Observations belong to one playback instance. Display-only positions never
//! acquire a fresh timestamp or participate in the completion threshold.
use chrono::{DateTime, Utc};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PositionObservation {
    pub ticks: i64,
    pub observed_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeartbeatPositions {
    pub reported: Option<i64>,
    pub effective: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PauseTransition {
    Paused,
    Unpaused,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PlaybackClock {
    last_observation: Option<PositionObservation>,
    baseline: Option<PositionObservation>,
    // Zero is a real display sample but is not a resumable seek.
    resume: Option<PositionObservation>,
    paused: bool,
    completed: bool,
    owns_now_playing: bool,
}

impl PlaybackClock {
    pub fn start(&mut self, ticks: Option<i64>, paused: bool, at: DateTime<Utc>) {
        self.paused = paused;
        self.owns_now_playing = true;
        self.baseline = Some(PositionObservation {
            ticks: ticks.unwrap_or(0).max(0),
            observed_at: at,
        });
        self.observe(ticks, at);
    }

    pub fn paused(&self) -> bool {
        self.paused
    }

    pub fn completed(&self) -> bool {
        self.completed
    }

    pub fn needs_now_playing(&self, reported: Option<i64>) -> bool {
        self.owns_now_playing && reported.is_none() && self.last_observation.is_none()
    }

    pub fn positions(
        &self,
        reported: Option<i64>,
        logical_item: i64,
        session: Option<(Option<i64>, Option<i64>)>,
    ) -> HeartbeatPositions {
        let session_ticks = session
            .filter(|(item, _)| self.owns_now_playing && *item == Some(logical_item))
            .and_then(|(_, ticks)| ticks);
        HeartbeatPositions {
            reported,
            effective: reported
                .or_else(|| self.last_observation.map(|p| p.ticks))
                .or(session_ticks)
                .or_else(|| self.baseline.map(|p| p.ticks)),
        }
    }

    /// Called only after the session was assigned to this instance.
    pub fn progress(
        &mut self,
        positions: HeartbeatPositions,
        paused: Option<bool>,
        at: DateTime<Utc>,
    ) -> Option<PauseTransition> {
        if self.completed {
            return None;
        }
        self.owns_now_playing |= positions.reported.is_some();
        self.observe(positions.reported, at);
        let paused = paused?;
        if self.paused == paused {
            return None;
        }
        self.paused = paused;
        // Re-anchor on state changes without inventing a new resume observation.
        if let Some(ticks) = positions.effective {
            self.baseline = Some(PositionObservation {
                ticks,
                observed_at: at,
            });
        }
        Some(if paused {
            PauseTransition::Paused
        } else {
            PauseTransition::Unpaused
        })
    }

    fn observe(&mut self, reported: Option<i64>, at: DateTime<Utc>) {
        if let Some(ticks) = reported.filter(|ticks| *ticks >= 0) {
            let point = PositionObservation {
                ticks,
                observed_at: at,
            };
            self.last_observation = Some(point);
            if ticks > 0 {
                self.resume = Some(point);
            }
        }
    }

    pub fn stop_observation(
        &self,
        reported: Option<i64>,
        explicitly_completed: bool,
        at: DateTime<Utc>,
    ) -> Option<PositionObservation> {
        if self.completed {
            return None;
        }
        match reported {
            Some(ticks) => Some(PositionObservation {
                ticks,
                observed_at: at,
            }),
            None if explicitly_completed => None,
            None => self.resume,
        }
    }

    pub fn complete(&mut self) -> bool {
        if self.completed {
            return false;
        }
        self.reset();
        self.completed = true;
        true
    }

    pub fn reset(&mut self) {
        *self = Self {
            paused: self.paused,
            ..Default::default()
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;

    #[test]
    fn display_respects_explicit_zero_instance_and_logical_item() {
        let mut clock = PlaybackClock::default();
        let same = Some((Some(42), Some(100)));
        let other = Some((Some(77), Some(300)));
        let now = DateTime::UNIX_EPOCH;
        assert_eq!(clock.positions(None, 42, same).effective, None);
        clock.start(None, false, now);
        assert!(clock.needs_now_playing(None));
        assert_eq!(clock.positions(None, 42, same).effective, Some(100));
        assert_eq!(clock.positions(None, 42, other).effective, Some(0));
        assert_eq!(clock.stop_observation(None, false, now), None);
        let seek = clock.positions(Some(30), 42, same);
        clock.progress(seek, None, now);
        assert!(!clock.needs_now_playing(None));
        assert_eq!(clock.positions(None, 42, same).effective, Some(30));
        let zero = clock.positions(Some(0), 42, same);
        assert_eq!(
            zero,
            HeartbeatPositions {
                reported: Some(0),
                effective: Some(0)
            }
        );
        clock.progress(zero, None, now);
        assert_eq!(clock.positions(None, 42, same).effective, Some(0));
        clock.reset();
        assert_eq!(clock.positions(None, 42, same).effective, None);
        assert_eq!(clock.stop_observation(None, false, now), None);
    }

    #[test]
    fn positionless_changes_preserve_seek_time_until_reset_or_completion() {
        let mut clock = PlaybackClock::default();
        let at = DateTime::UNIX_EPOCH;
        let later = at + Duration::hours(1);
        clock.start(Some(120), false, at);
        for (paused, expected) in [
            (Some(true), Some(PauseTransition::Paused)),
            (None, None),
            (Some(true), None),
            (Some(false), Some(PauseTransition::Unpaused)),
        ] {
            let positions = clock.positions(None, 42, None);
            assert_eq!(
                positions,
                HeartbeatPositions {
                    reported: None,
                    effective: Some(120)
                }
            );
            assert_eq!(clock.progress(positions, paused, later), expected);
            assert_eq!(clock.paused(), paused.unwrap_or(true));
            assert_eq!(
                clock.stop_observation(None, false, later),
                Some(PositionObservation {
                    ticks: 120,
                    observed_at: at
                })
            );
        }
        assert_eq!(clock.stop_observation(None, true, later), None);
        assert!(clock.complete());
        assert!(!clock.complete());
        let late = clock.positions(Some(99), 42, None);
        clock.progress(late, None, later);
        assert_eq!(clock.stop_observation(Some(99), false, later), None);
        assert_eq!(
            clock
                .positions(None, 42, Some((Some(42), Some(1))))
                .effective,
            None
        );
    }

    #[test]
    fn backward_seek_updates_effective_position_until_completion() {
        let mut clock = PlaybackClock::default();
        let t2 = DateTime::UNIX_EPOCH + Duration::seconds(20);
        let t3 = DateTime::UNIX_EPOCH + Duration::seconds(30);

        clock.start(Some(100), false, t2);
        // Seeking backwards (position 100 -> 50) at a newer report is valid.
        let backward_seek = clock.positions(Some(50), 42, None);
        clock.progress(backward_seek, Some(true), t3);
        assert!(clock.paused());
        assert_eq!(clock.positions(None, 42, None).effective, Some(50));

        assert!(clock.complete());
        assert!(clock.completed());
    }
}
