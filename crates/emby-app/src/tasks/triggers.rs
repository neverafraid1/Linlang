use chrono::{DateTime, Datelike, Duration, Utc};
use serde_json::{Value, json};

use super::ScheduledTaskRow;
use emby_db::repo::tasks::ScheduledOccurrence;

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
    next_run_after(triggers, Utc::now()).map(|_| ())
}

/// A disabled or startup-only schedule has no recurring run. One invalid
/// trigger invalidates the entire schedule, even alongside a valid trigger.
pub fn next_run_after(
    triggers: &Value,
    from: DateTime<Utc>,
) -> Result<Option<DateTime<Utc>>, String> {
    Ok(next_occurrence(triggers, from)?.map(|n| n.due_at))
}

// Preserve a valid deadline on replay, including legacy rows without a
// selected trigger. An explicit save also authorizes replacing corrupt data.
pub(super) fn needs_reschedule(current: &emby_db::repo::tasks::TaskSchedule, body: &Value) -> bool {
    current.task.triggers != *body || current.validate_occurrence().is_err()
}

pub(super) fn next_occurrence(
    triggers: &Value,
    from: DateTime<Utc>,
) -> Result<Option<ScheduledOccurrence>, String> {
    select_occurrence(triggers, from, false)
}

fn select_occurrence(
    triggers: &Value,
    from: DateTime<Utc>,
    startup: bool,
) -> Result<Option<ScheduledOccurrence>, String> {
    let entries = triggers
        .as_array()
        .ok_or("Task triggers must be a JSON array.")?;
    let mut winner: Option<(DateTime<Utc>, usize)> = None;
    let mut timed = false;
    // Compare at tick precision, retaining input order on ties. Persist the
    // index before PostgreSQL truncates the timestamp to microseconds.
    for (index, trigger) in entries.iter().enumerate() {
        let candidate = next_trigger(trigger, from)?.or_else(|| startup.then_some(from));
        timed |= trigger["MaxRuntimeTicks"].is_i64();
        if let Some(at) = candidate
            && winner.is_none_or(|(previous, _)| at < previous)
        {
            winner = Some((at, index));
        }
    }
    Ok(winner.map(|(due_at, index)| ScheduledOccurrence {
        due_at,
        trigger_index: timed.then_some(index),
    }))
}

pub(super) fn runtime_budget(
    triggers: &Value,
    occurrence: ScheduledOccurrence,
) -> Result<Option<std::time::Duration>, String> {
    validate_triggers(triggers)?;
    let entries = triggers.as_array().ok_or("Missing task triggers")?;
    let trigger = if let Some(index) = occurrence.trigger_index {
        Some(entries.get(index).ok_or("Missing occurrence trigger")?)
    } else {
        // Legacy timestamps have no stored origin. Prefer an exact UTC
        // calendar match, then the shortest interval, then startup alone.
        let before = occurrence
            .due_at
            .checked_sub_signed(Duration::microseconds(1))
            .ok_or("Invalid scheduled occurrence")?;
        let mut calendar = None;
        for trigger in entries {
            if matches!(
                trigger["Type"].as_str(),
                Some("DailyTrigger" | "WeeklyTrigger")
            ) && next_trigger(trigger, before)?
                .is_some_and(|at| at.timestamp_micros() == occurrence.due_at.timestamp_micros())
            {
                calendar = Some(trigger);
                break;
            }
        }
        calendar
            .or_else(|| {
                entries
                    .iter()
                    .filter(|t| t["Type"] == "IntervalTrigger")
                    .min_by_key(|t| t["IntervalTicks"].as_i64())
            })
            .or_else(|| entries.first())
    };
    Ok(trigger
        .and_then(|t| t["MaxRuntimeTicks"].as_u64())
        .map(|ticks| std::time::Duration::from_nanos(ticks * 100)))
}

fn next_trigger(trigger: &Value, from: DateTime<Utc>) -> Result<Option<DateTime<Utc>>, String> {
    let fields = trigger
        .as_object()
        .ok_or("Each task trigger must be an object.")?;
    for field in fields.keys() {
        if !matches!(
            field.as_str(),
            "Type"
                | "TimeOfDayTicks"
                | "IntervalTicks"
                | "SystemEvent"
                | "DayOfWeek"
                | "MaxRuntimeTicks"
        ) {
            return Err(format!("Unknown task trigger field {field}."));
        }
    }
    let kind = trigger
        .get("Type")
        .and_then(Value::as_str)
        .ok_or("Each task trigger must provide Type.")?;
    validate_max_runtime(trigger)?;
    let next = match kind {
        "IntervalTrigger" => {
            let duration = trigger
                .get("IntervalTicks")
                .and_then(Value::as_i64)
                .filter(|ticks| *ticks > 0)
                .and_then(ticks_to_duration)
                .ok_or("IntervalTrigger requires a positive IntervalTicks value in range.")?;
            from.checked_add_signed(duration)
        }
        "DailyTrigger" => next_time_of_day(from, time_of_day(trigger)?),
        "WeeklyTrigger" => {
            let day = trigger
                .get("DayOfWeek")
                .and_then(Value::as_str)
                .and_then(day_of_week)
                .ok_or("WeeklyTrigger requires a valid DayOfWeek value.")?;
            next_weekly_time(from, time_of_day(trigger)?, day)
        }
        "StartupTrigger" => return Ok(None),
        _ => {
            return Err(format!(
                "Task trigger type {kind} is not supported by Linlang."
            ));
        }
    };
    next.map(Some)
        .ok_or_else(|| format!("{kind} exceeds the supported date range."))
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

fn time_of_day(trigger: &Value) -> Result<i64, String> {
    let Some(ticks) = trigger.get("TimeOfDayTicks").and_then(Value::as_i64) else {
        return Err("DailyTrigger requires a TimeOfDayTicks value.".into());
    };
    if !(0..TICKS_PER_DAY).contains(&ticks) {
        return Err("TimeOfDayTicks must be within a single day.".into());
    }
    Ok(ticks)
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
        candidate.checked_add_signed(Duration::days(1))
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
        candidate.checked_add_signed(Duration::days(7))
    }
}

pub(super) fn has_startup_trigger(triggers: &Value) -> bool {
    triggers.as_array().is_some_and(|entries| {
        entries
            .iter()
            .any(|trigger| trigger.get("Type").and_then(Value::as_str) == Some("StartupTrigger"))
    })
}

pub(super) fn initial_occurrence(
    task: &ScheduledTaskRow,
    now: DateTime<Utc>,
) -> Result<Option<ScheduledOccurrence>, String> {
    if task.state != "Idle" {
        return Ok(None);
    }
    let next = select_occurrence(&task.triggers, now, true)?;
    Ok(
        if task.next_run_at.is_none() || has_startup_trigger(&task.triggers) {
            next
        } else {
            None
        },
    )
}

#[cfg(test)]
pub(super) fn initial_run(
    task: &ScheduledTaskRow,
    now: DateTime<Utc>,
) -> Result<Option<DateTime<Utc>>, String> {
    Ok(initial_occurrence(task, now)?.map(|n| n.due_at))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runtime_follows_the_winning_occurrence_even_within_one_microsecond() -> anyhow::Result<()> {
        let schedule = json!([
            {"Type":"IntervalTrigger","IntervalTicks":9,"MaxRuntimeTicks":500},
            {"Type":"IntervalTrigger","IntervalTicks":1,"MaxRuntimeTicks":2},
            {"Type":"IntervalTrigger","IntervalTicks":1},
            {"Type":"StartupTrigger","MaxRuntimeTicks":42}
        ]);
        for (startup, index, nanos) in [(false, 1, 200), (true, 3, 4200)] {
            let winner = select_occurrence(&schedule, DateTime::UNIX_EPOCH, startup)
                .map_err(anyhow::Error::msg)?
                .ok_or_else(|| anyhow::anyhow!("missing winner"))?;
            assert_eq!(winner.trigger_index, Some(index));
            assert_eq!(
                runtime_budget(&schedule, winner).map_err(anyhow::Error::msg)?,
                Some(std::time::Duration::from_nanos(nanos))
            );
        }
        Ok(())
    }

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
    fn rejects_partial_schedules_and_unknown_fields_instead_of_skipping_them() {
        let now = Utc::now();
        for bad in [
            json!({"Type": "IntervalTrigger", "IntervalTicks": -1}),
            json!({"Type": "UnknownTrigger"}),
            json!({"Type": "StartupTrigger", "MaxRunTime": 100}),
        ] {
            let mixed = json!([{"Type": "DailyTrigger", "TimeOfDayTicks": 0}, bad]);
            assert!(next_run_after(&mixed, now).is_err(), "{mixed}");
        }
        assert!(next_run_after(&hourly_triggers(), DateTime::<Utc>::MAX_UTC).is_err());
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
            next_run_after(&daily, from).map_err(anyhow::Error::msg)?,
            Some("2026-07-29T02:00:00Z".parse::<DateTime<Utc>>()?)
        );

        let weekly = json!([{
            "Type": "WeeklyTrigger",
            "TimeOfDayTicks": 108_000_000_000i64,
            "DayOfWeek": "Sunday"
        }]);
        assert_eq!(
            next_run_after(&weekly, from).map_err(anyhow::Error::msg)?,
            Some("2026-08-02T03:00:00Z".parse::<DateTime<Utc>>()?)
        );

        let interval = json!([{"Type": "IntervalTrigger", "IntervalTicks": 36_000_000_000i64}]);
        assert_eq!(
            next_run_after(&interval, from).map_err(anyhow::Error::msg)?,
            Some(from + Duration::hours(1))
        );

        let startup_only = json!([{"Type": "StartupTrigger"}]);
        assert!(has_startup_trigger(&startup_only));
        assert_eq!(
            next_run_after(&startup_only, from).map_err(anyhow::Error::msg)?,
            None
        );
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
        assert_eq!(
            initial_run(&task, now).map_err(anyhow::Error::msg)?,
            Some(now)
        );
        assert_eq!(
            next_run_after(&task.triggers, now + Duration::minutes(5))
                .map_err(anyhow::Error::msg)?,
            None
        );

        for state in ["Running", "Cancelling"] {
            task.state = state.into();
            assert_eq!(
                initial_run(&task, now).map_err(anyhow::Error::msg)?,
                None,
                "{state}"
            );
        }

        task.state = "Idle".into();
        task.next_run_at = Some(now + Duration::hours(3));
        assert_eq!(
            initial_run(&task, now).map_err(anyhow::Error::msg)?,
            Some(now)
        );

        task.triggers = json!([{"Type": "StartupTrigger"}, {"Type": "DailyTrigger"}]);
        assert!(initial_run(&task, now).is_err());

        task.triggers = interval_triggers(TICKS_PER_HOUR);
        // InitialRun returns None to keep the stored next_run_at unchanged.
        assert_eq!(initial_run(&task, now).map_err(anyhow::Error::msg)?, None);
        task.next_run_at = None;
        let next = next_run_after(&task.triggers, now).map_err(anyhow::Error::msg)?;
        assert_eq!(next, Some(now + Duration::hours(1)));
        assert_eq!(initial_run(&task, now).map_err(anyhow::Error::msg)?, next);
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
            next_run_after(&managed, from).map_err(anyhow::Error::msg)?,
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
