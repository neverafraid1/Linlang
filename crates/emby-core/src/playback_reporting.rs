//! Persisted reporting policy and shared time limits.
use crate::error::{DomainError, DomainResult};
use serde::{Deserialize, Serialize};

pub const PLAYBACK_REPORTING_SETTING_KEY: &str = "playback_reporting_config";
pub const DEFAULT_PLAYBACK_RETENTION_DAYS: i32 = 90;
pub const MAX_PLAYBACK_RETENTION_DAYS: i32 = 3650;
pub const DEFAULT_MIN_PLAYBACK_DURATION_SECS: i32 = 15;
pub const MAX_MIN_PLAYBACK_DURATION_SECS: i32 = 3600;
pub const DEFAULT_PLAYBACK_QUEUE_CAPACITY: usize = 4096;
/// A gap strictly longer than this ends a continuous playback interval.
pub const STALE_PLAYBACK_TIMEOUT_SECS: i64 = 120;
pub const STOPPED_PLAYBACK_TTL_SECS: i64 = 30;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct PlaybackReportingConfig {
    pub enabled: bool,
    pub retention_days: i32,
    pub ignore_short_plays: bool,
    pub min_duration_secs: i32,
}

// Retention-only rows are supported. Never infer a deletion policy from
// an existing object that omits or misspells RetentionDays.
#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct PersistedPlaybackReportingConfig {
    #[serde(default = "default_enabled")]
    enabled: bool,
    retention_days: i32,
    #[serde(default = "default_enabled")]
    ignore_short_plays: bool,
    #[serde(default = "default_min_duration")]
    min_duration_secs: i32,
}

fn default_enabled() -> bool {
    true
}

fn default_min_duration() -> i32 {
    DEFAULT_MIN_PLAYBACK_DURATION_SECS
}

impl Default for PlaybackReportingConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            retention_days: DEFAULT_PLAYBACK_RETENTION_DAYS,
            ignore_short_plays: true,
            min_duration_secs: DEFAULT_MIN_PLAYBACK_DURATION_SECS,
        }
    }
}

impl PlaybackReportingConfig {
    pub fn sanitized(mut self) -> Self {
        self.retention_days = self.retention_days.clamp(0, MAX_PLAYBACK_RETENTION_DAYS);
        self.min_duration_secs = self
            .min_duration_secs
            .clamp(0, MAX_MIN_PLAYBACK_DURATION_SECS);
        self
    }

    pub fn parse_persisted(raw: Option<&str>) -> DomainResult<Self> {
        let Some(raw) = raw else {
            return Ok(Self::default());
        };
        let invalid = || {
            DomainError::InvalidConfiguration(
                "Malformed persisted playback reporting configuration".into(),
            )
        };
        // Serde also accepts positional arrays for structs, including [] with defaults.
        if !raw.trim_start().starts_with('{') {
            return Err(invalid());
        }
        let cfg: PersistedPlaybackReportingConfig =
            serde_json::from_str(raw).map_err(|_| invalid())?;
        if !(0..=MAX_PLAYBACK_RETENTION_DAYS).contains(&cfg.retention_days)
            || !(0..=MAX_MIN_PLAYBACK_DURATION_SECS).contains(&cfg.min_duration_secs)
        {
            return Err(invalid());
        }
        Ok(Self {
            enabled: cfg.enabled,
            retention_days: cfg.retention_days,
            ignore_short_plays: cfg.ignore_short_plays,
            min_duration_secs: cfg.min_duration_secs,
        })
    }

    pub fn to_json_string(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(&self.clone().sanitized())
    }

    /// Effective minimum net playback duration (seconds) used consistently by
    /// both stop-time short-play deletion and report queries.
    pub fn effective_min_duration_secs(&self) -> i32 {
        if self.ignore_short_plays {
            self.min_duration_secs
                .clamp(0, MAX_MIN_PLAYBACK_DURATION_SECS)
        } else {
            0
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn persisted_retention_defaults_only_on_absence_and_preserves_zero() -> DomainResult<()> {
        assert_eq!(
            PlaybackReportingConfig::parse_persisted(None)?.retention_days,
            90
        );
        let disabled = PlaybackReportingConfig::parse_persisted(Some(r#"{"RetentionDays":0}"#))?;
        assert_eq!(
            disabled,
            PlaybackReportingConfig {
                retention_days: 0,
                ..Default::default()
            }
        );
        let saved = disabled
            .to_json_string()
            .map_err(|e| DomainError::InvalidConfiguration(e.to_string()))?;
        assert_eq!(
            PlaybackReportingConfig::parse_persisted(Some(&saved))?,
            disabled
        );
        for raw in [
            "",
            "[]",
            "null",
            "{}",
            r#"{"retention_days":0}"#,
            r#"{"RetentionDay":0}"#,
            r#"{"RetentionDays":90,"Unknown":false}"#,
            r#"{"RetentionDays":0,"RetentionDays":90}"#,
            r#"{"RetentionDays":0,"MinDurationSecs":3601}"#,
            r#"{"RetentionDays":0,"#,
            r#"{"RetentionDays":"abc"}"#,
            r#"{"RetentionDays":-5}"#,
            r#"{"RetentionDays":3651}"#,
        ] {
            assert!(PlaybackReportingConfig::parse_persisted(Some(raw)).is_err());
        }
        Ok(())
    }

    #[test]
    fn config_clamps_bounds_and_disables_min_duration_when_filter_off() {
        let cfg = PlaybackReportingConfig {
            enabled: true,
            retention_days: -10,
            ignore_short_plays: true,
            min_duration_secs: 9999,
        }
        .sanitized();
        assert_eq!(cfg.retention_days, 0);
        assert_eq!(cfg.min_duration_secs, MAX_MIN_PLAYBACK_DURATION_SECS);
        assert_eq!(
            cfg.effective_min_duration_secs(),
            MAX_MIN_PLAYBACK_DURATION_SECS
        );

        let no_filter = PlaybackReportingConfig {
            enabled: true,
            retention_days: 90,
            ignore_short_plays: false,
            min_duration_secs: 15,
        };
        assert_eq!(no_filter.effective_min_duration_secs(), 0);
    }
}
