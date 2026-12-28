use chrono::{DateTime, Datelike, Duration, Utc};
use serde_json::{Value, json};

use super::ScheduledTaskRow;

pub(super) const CATCH_UP_DEFAULT_INTERVAL_TICKS: i64 = 432_000_000_000;
pub(super) const TICKS_PER_HOUR: i64 = 36_000_000_000;
pub(super) const TICKS_PER_DAY: i64 = 864_000_000_000;

pub(super) fn hourly_triggers() -> Value {
    interval_triggers(TICKS_PER_HOUR)
}

pub(super) fn daily_triggers() -> Value {
    interval_triggers(TICKS_PER_DAY)
}

pub(super) fn interval_triggers(interval_ticks: i64) -> Value {
    json!([{
        "Type": "IntervalTrigger",
        "IntervalTicks": interval_ticks,
    }])
}

pub(super) fn no_triggers() -> Value {
    json!([])
}

pub(super) fn managed_catch_up_triggers() -> Value {
    interval_triggers(CATCH_UP_DEFAULT_INTERVAL_TICKS)
}

pub fn validate_triggers(triggers: &Value) -> Result<(), String> {
    let Some(entries) = triggers.as_array() else {
        return Err("Task triggers must be a JSON array.".into());
    };
    for trigger in entries {
        let Some(kind) = trigger.get("Type").and_then(Value::as_str) else {
            return Err("Each task trigger must provide Type.".into());
        };
        validate_max_runtime(trigger)?;
        match kind {
            "IntervalTrigger" => {
                let Some(ticks) = trigger.get("IntervalTicks").and_then(Value::as_i64) else {
                    return Err("IntervalTrigger requires a positive IntervalTicks value.".into());
                };
                if ticks <= 0 || ticks.checked_mul(100).is_none() {
                    return Err("IntervalTicks is outside Linlang's supported range.".into());
                }
            }
            "DailyTrigger" => validate_time_of_day(trigger)?,
            "WeeklyTrigger" => {
                validate_time_of_day(trigger)?;
                if trigger
                    .get("DayOfWeek")
                    .and_then(Value::as_str)
                    .and_then(day_of_week)
                    .is_none()
                {
                    return Err("WeeklyTrigger requires a valid DayOfWeek value.".into());
                }
            }
            "StartupTrigger" => {}
            _ => {
                return Err(format!(
                    "Task trigger type {kind} is not supported by Linlang."
                ));
            }
        }
    }
    Ok(())
}

fn validate_max_runtime(trigger: &Value) -> Result<(), String> {
    let Some(value) = trigger.get("MaxRuntimeTicks") else {
        return Ok(());
    };
    if value.is_null() {
        return Ok(());
    }
    let Some(ticks) = value.as_i64() else {
        return Err("MaxRuntimeTicks must be a positive integer or null.".into());
    };
    if ticks <= 0 || ticks.checked_mul(100).is_none() {
        return Err("MaxRuntimeTicks is outside Linlang's supported range.".into());
    }
    Ok(())
}

fn validate_time_of_day(trigger: &Value) -> Result<(), String> {
    let Some(ticks) = trigger.get("TimeOfDayTicks").and_then(Value::as_i64) else {
        return Err("DailyTrigger requires a TimeOfDayTicks value.".into());
    };
    if !(0..TICKS_PER_DAY).contains(&ticks) {
        return Err("TimeOfDayTicks must be within a single day.".into());
    }
    Ok(())
}

fn day_of_week(value: &str) -> Option<u32> {
    match value {
        "Sunday" => Some(0),
        "Monday" => Some(1),
        "Tuesday" => Some(2),
        "Wednesday" => Some(3),
        "Thursday" => Some(4),
        "Friday" => Some(5),
        "Saturday" => Some(6),
        _ => None,
    }
}

fn ticks_to_duration(ticks: i64) -> Option<Duration> {
    ticks.checked_mul(100).map(Duration::nanoseconds)
}

fn next_time_of_day(from: DateTime<Utc>, ticks: i64) -> Option<DateTime<Utc>> {
    let time = ticks_to_duration(ticks)?;
    let midnight = from.date_naive().and_hms_opt(0, 0, 0)?;
    let candidate = DateTime::from_naive_utc_and_offset(midnight.checked_add_signed(time)?, Utc);
    if candidate > from {
        Some(candidate)
    } else {
        Some(candidate + Duration::days(1))
    }
}

fn next_weekly_time(from: DateTime<Utc>, ticks: i64, target_day: u32) -> Option<DateTime<Utc>> {
    let current_day = from.weekday().num_days_from_sunday();
    let days_until = (target_day + 7 - current_day) % 7;
    let date = from
        .date_naive()
        .checked_add_signed(Duration::days(i64::from(days_until)))?;
    let time = ticks_to_duration(ticks)?;
    let midnight = date.and_hms_opt(0, 0, 0)?;
    let candidate = DateTime::from_naive_utc_and_offset(midnight.checked_add_signed(time)?, Utc);
    if candidate > from {
        Some(candidate)
    } else {
        Some(candidate + Duration::days(7))
    }
}

pub(super) fn has_startup_trigger(triggers: &Value) -> bool {
    triggers.as_array().is_some_and(|entries| {
        entries
            .iter()
            .any(|trigger| trigger.get("Type").and_then(Value::as_str) == Some("StartupTrigger"))
    })
}

pub fn next_run_after(triggers: &Value, from: DateTime<Utc>) -> Option<DateTime<Utc>> {
    triggers
        .as_array()?
        .iter()
        .filter_map(
            |trigger| match trigger.get("Type").and_then(Value::as_str) {
                Some("IntervalTrigger") => trigger
                    .get("IntervalTicks")
                    .and_then(Value::as_i64)
                    .and_then(ticks_to_duration)
                    .and_then(|duration| from.checked_add_signed(duration)),
                Some("DailyTrigger") => trigger
                    .get("TimeOfDayTicks")
                    .and_then(Value::as_i64)
                    .and_then(|ticks| next_time_of_day(from, ticks)),
                Some("WeeklyTrigger") => trigger
                    .get("TimeOfDayTicks")
                    .and_then(Value::as_i64)
                    .zip(
                        trigger
                            .get("DayOfWeek")
                            .and_then(Value::as_str)
                            .and_then(day_of_week),
                    )
                    .and_then(|(ticks, day)| next_weekly_time(from, ticks, day)),
                _ => None,
            },
        )
        .min()
}

pub(super) fn initial_run(task: &ScheduledTaskRow, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    if task.state != "Idle" {
        return None;
    }
    if has_startup_trigger(&task.triggers) {
        Some(now)
    } else if task.next_run_at.is_none() {
        next_run_after(&task.triggers, now)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_empty_or_interval_triggers() {
        assert_eq!(validate_triggers(&json!([])), Ok(()));
        let interval = interval_triggers(100);
        assert_eq!(
            interval,
            json!([{"Type": "IntervalTrigger", "IntervalTicks": 100}])
        );
        assert_eq!(validate_triggers(&interval), Ok(()));
    }

    #[test]
    fn accepts_the_schedulable_trigger_shapes_used_by_emby() {
        for triggers in [
            json!([{"Type": "StartupTrigger"}]),
            json!([{"Type": "DailyTrigger", "TimeOfDayTicks": 72_000_000_000i64}]),
            json!([{
                "Type": "WeeklyTrigger",
                "TimeOfDayTicks": 108_000_000_000i64,
                "DayOfWeek": "Sunday"
            }]),
        ] {
            assert_eq!(validate_triggers(&triggers), Ok(()), "{triggers}");
        }
    }

    #[test]
    fn rejects_invalid_trigger_shapes() {
        let overflow_ticks = i64::MAX / 100 + 1;
        for triggers in [
            json!({}),
            json!([{}]),
            json!([{"Type": "UnsupportedTrigger"}]),
            json!([{"Type": "IntervalTrigger"}]),
            json!([{"Type": "IntervalTrigger", "IntervalTicks": 0}]),
            json!([{"Type": "IntervalTrigger", "IntervalTicks": -1}]),
            json!([{"Type": "IntervalTrigger", "IntervalTicks": overflow_ticks}]),
            json!([{"Type": "DailyTrigger"}]),
            json!([{"Type": "DailyTrigger", "TimeOfDayTicks": -1}]),
            json!([{"Type": "DailyTrigger", "TimeOfDayTicks": TICKS_PER_DAY}]),
            json!([{"Type": "DailyTrigger", "TimeOfDayTicks": i64::MAX}]),
            json!([{"Type": "WeeklyTrigger", "TimeOfDayTicks": 0}]),
            json!([{"Type": "WeeklyTrigger", "TimeOfDayTicks": 0, "DayOfWeek": "Funday"}]),
            json!([{"Type": "DailyTrigger", "TimeOfDayTicks": 0, "MaxRuntimeTicks": 0}]),
            json!([{"Type": "DailyTrigger", "TimeOfDayTicks": 0, "MaxRuntimeTicks": -1}]),
            json!([{"Type": "DailyTrigger", "TimeOfDayTicks": 0, "MaxRuntimeTicks": "one hour"}]),
            json!([{
                "Type": "DailyTrigger",
                "TimeOfDayTicks": 0,
                "MaxRuntimeTicks": overflow_ticks
            }]),
        ] {
            assert!(
                validate_triggers(&triggers).is_err(),
                "accepted invalid triggers {triggers}"
            );
        }
    }

    #[test]
    fn accepts_emby_task_time_limits() {
        let limited = json!([{
            "Type": "DailyTrigger",
            "TimeOfDayTicks": 72_000_000_000i64,
            "MaxRuntimeTicks": 144_000_000_000i64
        }]);
        let unlimited = json!([{
            "Type": "DailyTrigger",
            "TimeOfDayTicks": 0,
            "MaxRuntimeTicks": null
        }]);
        assert_eq!(validate_triggers(&limited), Ok(()));
        assert_eq!(validate_triggers(&unlimited), Ok(()));
    }

    #[test]
    fn computes_daily_weekly_and_interval_next_runs() -> anyhow::Result<()> {
        let from = "2026-07-29T01:30:00Z".parse::<DateTime<Utc>>()?;
        let daily = json!([{"Type": "DailyTrigger", "TimeOfDayTicks": 72_000_000_000i64}]);
        assert_eq!(
            next_run_after(&daily, from),
            Some("2026-07-29T02:00:00Z".parse::<DateTime<Utc>>()?)
        );

        let weekly = json!([{
            "Type": "WeeklyTrigger",
            "TimeOfDayTicks": 108_000_000_000i64,
            "DayOfWeek": "Sunday"
        }]);
        assert_eq!(
            next_run_after(&weekly, from),
            Some("2026-08-02T03:00:00Z".parse::<DateTime<Utc>>()?)
        );

        let interval = json!([{"Type": "IntervalTrigger", "IntervalTicks": 36_000_000_000i64}]);
        assert_eq!(
            next_run_after(&interval, from),
            Some(from + Duration::hours(1))
        );

        let startup_only = json!([{"Type": "StartupTrigger"}]);
        assert!(has_startup_trigger(&startup_only));
        assert_eq!(next_run_after(&startup_only, from), None);
        Ok(())
    }

    #[test]
    fn startup_trigger_runs_on_boot_but_not_after_every_completion() -> anyhow::Result<()> {
        let now = "2026-07-29T01:30:00Z".parse::<DateTime<Utc>>()?;
        let mut task = ScheduledTaskRow {
            id: "test-task".into(),
            key: "TestTask".into(),
            name: "Test task".into(),
            description: None,
            category: None,
            state: "Idle".into(),
            current_progress: None,
            last_execution_result: None,
            triggers: json!([{"Type": "StartupTrigger"}]),
            is_hidden: false,
            started_at: None,
            next_run_at: None,
        };
        assert_eq!(initial_run(&task, now), Some(now));
        assert_eq!(
            next_run_after(&task.triggers, now + Duration::minutes(5)),
            None
        );

        for state in ["Running", "Cancelling"] {
            task.state = state.into();
            assert_eq!(initial_run(&task, now), None, "{state}");
        }

        task.state = "Idle".into();
        task.next_run_at = Some(now + Duration::hours(3));
        assert_eq!(initial_run(&task, now), Some(now));

        task.triggers = interval_triggers(TICKS_PER_HOUR);
        // InitialRun returns None to keep the stored next_run_at unchanged.
        assert_eq!(initial_run(&task, now), None);
        task.next_run_at = None;
        let next = next_run_after(&task.triggers, now);
        assert_eq!(next, Some(now + Duration::hours(1)));
        assert_eq!(initial_run(&task, now), next);
        Ok(())
    }

    #[test]
    fn managed_catch_up_trigger_uses_exact_twelve_hour_shape() -> anyhow::Result<()> {
        let managed = managed_catch_up_triggers();
        assert_eq!(CATCH_UP_DEFAULT_INTERVAL_TICKS, 432_000_000_000);
        assert_eq!(
            managed,
            json!([{"Type": "IntervalTrigger", "IntervalTicks": 432_000_000_000i64}])
        );
        assert_eq!(validate_triggers(&managed), Ok(()));
        let from = "2026-07-29T01:30:00Z".parse::<DateTime<Utc>>()?;
        assert_eq!(
            next_run_after(&managed, from),
            Some(from + Duration::hours(12))
        );

        let custom = json!([{
            "Type": "IntervalTrigger",
            "IntervalTicks": 432_000_000_000i64,
            "MaxRuntimeTicks": 36_000_000_000i64
        }]);
        assert_ne!(managed, custom);
        Ok(())
    }
}
