//! Playback reporting queries and settings for Emby and the admin console.
use crate::{AppError, AppResult, sessions::SessionUpdates};
use chrono::{DateTime, Duration as ChronoDuration, NaiveDate, NaiveTime, Utc};
use emby_core::playback_reporting::PlaybackReportingConfig;
use emby_db::repo::playback_reporting::{
    AssetBucketRow, BreakdownDimension, BreakdownRow, DailyTotalRow, MediaRankingRow,
    PlaybackHistoryFilter, PlaybackStatsFilter, UserActivitySummaryRow, clamp_tz_offset_mins,
    uuid_to_raw, validated_user_id,
};
use emby_dto::admin::{
    LibraryAssetBucket, LibraryAssetSummary, PlaybackBreakdownItem, PlaybackDailyPoint,
    PlaybackHistoryEntry, PlaybackHistoryPage, PlaybackHistoryQuery, PlaybackMediaRank,
    PlaybackStatsCleanupRequest, PlaybackStatsCleanupResult, PlaybackStatsSettings,
    PlaybackStatsSummary, PlaybackStatsSummaryQuery, PlaybackStatsTotals, PlaybackStatsUserOption,
    PlaybackUserRank, UpdatePlaybackStatsSettingsPayload,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use uuid::Uuid;

#[derive(Clone)]
pub struct Reports {
    pool: emby_db::PgPool,
    jobs: crate::runtime::JobRuntime,
    reports: Arc<super::PlaybackReportingState>,
    queue: Option<super::PlaybackReportingQueue>,
    updates: Arc<SessionUpdates>,
    transcode_manager: Arc<emby_media::transcode::TranscodeManager>,
}
impl crate::runtime::ServiceFactory {
    pub fn reports(
        &self,
        reports: Arc<super::PlaybackReportingState>,
        updates: Arc<SessionUpdates>,
        transcode_manager: Arc<emby_media::transcode::TranscodeManager>,
    ) -> Reports {
        Reports {
            pool: self.db.clone(),
            jobs: self.jobs.clone(),
            reports,
            queue: self.playback_reporting_queue.clone(),
            updates,
            transcode_manager,
        }
    }
}
// The dashboard sends an empty selection for "all users". A supplied ID
// that collapses to nothing must never widen a query to every account.
fn user_filter(raw: Option<&str>) -> AppResult<Option<String>> {
    raw.filter(|id| !id.trim().is_empty())
        .map(validated_user_id)
        .transpose()
        .map_err(Into::into)
}

fn parse_csv_types(raw: Option<&str>) -> Vec<String> {
    raw.unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .collect()
}

fn parse_naive_date(raw: Option<&str>, fallback: NaiveDate) -> AppResult<NaiveDate> {
    let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(fallback);
    };
    NaiveDate::parse_from_str(s, "%Y-%m-%d")
        .map_err(|_| AppError::ValidationError(format!("Invalid date '{s}', expected YYYY-MM-DD")))
}

fn date_range_error() -> AppError {
    AppError::ValidationError("Playback date range is out of bounds".into())
}

/// Converts an inclusive local date range `[from_date, to_date]` with timezone
/// offset `tz_offset_mins` into a half-open UTC range `[start_utc, end_utc)`.
fn local_date_range_to_utc(
    from_date: NaiveDate,
    to_date: NaiveDate,
    tz_offset_mins: i32,
) -> AppResult<(DateTime<Utc>, DateTime<Utc>)> {
    let offset = ChronoDuration::minutes(i64::from(clamp_tz_offset_mins(tz_offset_mins)));
    let midnight_utc = |date: NaiveDate| {
        date.and_time(NaiveTime::MIN)
            .and_utc()
            .checked_sub_signed(offset)
            .ok_or_else(date_range_error)
    };
    let end_exclusive = to_date.succ_opt().ok_or_else(date_range_error)?;
    Ok((midnight_utc(from_date)?, midnight_utc(end_exclusive)?))
}

fn server_local_tz_offset_mins() -> i32 {
    clamp_tz_offset_mins(chrono::Local::now().offset().local_minus_utc() / 60)
}

fn today_in_offset(tz_offset_mins: i32) -> NaiveDate {
    let offset = ChronoDuration::minutes(i64::from(clamp_tz_offset_mins(tz_offset_mins)));
    (Utc::now() + offset).date_naive()
}

/// Resolves Emby `PlaybackReporting` window (`days`, `end_date`) in the server's
/// local timezone into `(from_date, to_date, start_utc, end_utc, tz_offset_mins)`.
///
/// Upstream Emby `PlaybackReporting` uses `end - (days - 1)` for `PlayActivity`'s
/// date axis (`include_extra_day = false`), while `ActivityRepository` report
/// queries (`HourlyReport`, `BreakdownReport`, `MoviesReport`, `TvShowsReport`,
/// `user_activity`, `UserPlaylist`) use `end - days` inclusive (`include_extra_day = true`).
type EmbyWindow = (NaiveDate, NaiveDate, DateTime<Utc>, DateTime<Utc>, i32);

fn resolve_emby_window(
    days: Option<i32>,
    end_date: Option<&str>,
    include_extra_day: bool,
) -> AppResult<EmbyWindow> {
    let tz = server_local_tz_offset_mins();
    let days = days.unwrap_or(28).clamp(1, 3650);
    let end = parse_naive_date(end_date, today_in_offset(tz))?;
    let span = if include_extra_day { days } else { days - 1 };
    let start = end
        .checked_sub_signed(ChronoDuration::days(i64::from(span)))
        .ok_or_else(date_range_error)?;
    let (start_utc, end_utc) = local_date_range_to_utc(start, end, tz)?;
    Ok((start, end, start_utc, end_utc, tz))
}

fn format_emby_duration_summary(total_secs: i64, empty_label: &str) -> String {
    let secs = total_secs.max(0);
    let total_days = secs / 86_400;
    let years = total_days / 365;
    let rem_days = total_days % 365;
    let weeks = rem_days / 7;
    let days = rem_days % 7;
    let hours = (secs % 86_400) / 3600;
    let mins = (secs % 3600) / 60;

    let mut out = String::new();
    if years > 0 {
        out.push_str(&format!("{years}y "));
    }
    if weeks > 0 {
        out.push_str(&format!("{weeks}w "));
    }
    if days > 0 {
        out.push_str(&format!("{days}d "));
    }
    if hours > 0 {
        out.push_str(&format!("{hours}h "));
    }
    if mins > 0 {
        out.push_str(&format!("{mins}m "));
    }
    if out.is_empty() {
        empty_label.to_string()
    } else {
        out
    }
}

// Historical IDs may belong to removed accounts or non-UUID imports. Keep
// their report rows, but only look up distinct, addressable local users.
fn report_users<'a>(ids: impl Iterator<Item = &'a str>) -> Vec<Uuid> {
    ids.filter_map(|id| Uuid::parse_str(id).ok())
        .collect::<HashSet<_>>()
        .into_iter()
        .collect()
}

async fn load_user_names(
    pool: &emby_db::PgPool,
    ids: Vec<Uuid>,
) -> AppResult<HashMap<String, String>> {
    Ok(emby_db::repo::users::get_names_by_ids(pool, &ids)
        .await?
        .into_iter()
        .map(|(id, name)| (uuid_to_raw(id), name))
        .collect())
}

async fn load_user_lookup(
    pool: &emby_db::PgPool,
    ids: &[Uuid],
) -> AppResult<HashMap<String, (String, Option<String>)>> {
    Ok(emby_db::repo::users::names_with_primary_tags(pool, ids)
        .await?
        .into_iter()
        .map(|(id, name, tag)| (uuid_to_raw(id), (name, tag)))
        .collect())
}

// ── Standard Emby `/user_usage_stats/*` Handlers ────────────────

#[derive(Debug, Deserialize, Default)]
#[serde(default)]
pub struct EmbyPlayActivityQuery {
    #[serde(alias = "Days")]
    days: Option<i32>,
    #[serde(alias = "EndDate", alias = "endDate")]
    end_date: Option<String>,
    #[serde(alias = "Filter")]
    filter: Option<String>,
    #[serde(alias = "DataType", alias = "dataType")]
    data_type: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum EmbyReport {
    DailyActivity,
    Breakdown,
    TopMedia,
    UserActivity,
    Playlist,
}

impl EmbyFilteredWindowQuery {
    fn stats_filter(
        &self,
        state: &Reports,
        report: EmbyReport,
    ) -> AppResult<(NaiveDate, NaiveDate, PlaybackStatsFilter)> {
        let (from_date, to_date, start_utc, end_utc, tz) = resolve_emby_window(
            self.days,
            self.end_date.as_deref(),
            report != EmbyReport::DailyActivity,
        )?;
        let min_duration_secs = if report != EmbyReport::UserActivity {
            state.reports.get_config().effective_min_duration_secs()
        } else {
            0
        };
        Ok((
            from_date,
            to_date,
            PlaybackStatsFilter {
                start_utc: Some(start_utc),
                end_utc: Some(end_utc),
                tz_offset_mins: tz,
                user_id_raw: user_filter(self.user_id.as_deref())?,
                item_types: match report {
                    EmbyReport::TopMedia | EmbyReport::UserActivity => Vec::new(),
                    _ => parse_csv_types(self.filter.as_deref()),
                },
                min_duration_secs,
                exclude_ignored_users: report != EmbyReport::Playlist,
            },
        ))
    }
}

pub async fn emby_play_activity(
    state: &Reports,
    q: EmbyPlayActivityQuery,
) -> AppResult<Vec<Value>> {
    let (from_date, to_date, filter) = EmbyFilteredWindowQuery {
        days: q.days,
        end_date: q.end_date,
        user_id: None,
        filter: q.filter,
    }
    .stats_filter(state, EmbyReport::DailyActivity)?;
    let count_mode = q
        .data_type
        .as_deref()
        .is_some_and(|v| v.eq_ignore_ascii_case("count"));

    let rows =
        emby_db::repo::playback_reporting::query_daily_user_usage(&state.pool, &filter, count_mode)
            .await?;

    let mut by_user: HashMap<String, HashMap<String, i64>> = HashMap::new();
    for r in rows {
        by_user
            .entry(r.user_id_raw)
            .or_default()
            .insert(r.day, r.value);
    }
    let user_names = load_user_names(
        &state.pool,
        report_users(by_user.keys().map(String::as_str)),
    )
    .await?;
    // Emby's PlaybackReporting always appends an empty `labels_user` entry so
    // chart consumers receive the full date axis even when there are no plays.
    by_user.insert("labels_user".into(), HashMap::new());

    let mut date_keys = Vec::new();
    let mut cursor = from_date;
    while cursor <= to_date {
        date_keys.push(cursor.format("%Y-%m-%d").to_string());
        cursor += ChronoDuration::days(1);
    }

    let mut result: Vec<(String, Value)> = Vec::with_capacity(by_user.len());
    for (uid, usage_map) in by_user {
        let mut full_usage = BTreeMap::new();
        for d in &date_keys {
            full_usage.insert(d.clone(), usage_map.get(d).copied().unwrap_or(0));
        }
        let user_name = if uid == "labels_user" {
            "labels_user".to_string()
        } else {
            user_names.get(&uid).cloned().unwrap_or_else(|| uid.clone())
        };
        let sort_key = user_name.to_ascii_lowercase();
        result.push((
            sort_key,
            json!({
                "user_id": uid,
                "user_name": user_name,
                "user_usage": full_usage,
            }),
        ));
    }
    result.sort_by(|a, b| a.0.cmp(&b.0));
    let payload: Vec<Value> = result.into_iter().map(|(_, v)| v).collect();
    Ok(payload)
}

#[derive(Debug, Deserialize, Default)]
#[serde(default)]
pub struct EmbyFilteredWindowQuery {
    #[serde(alias = "UserId", alias = "UserID", alias = "userId")]
    user_id: Option<String>,
    #[serde(alias = "Days")]
    days: Option<i32>,
    #[serde(alias = "EndDate", alias = "endDate")]
    end_date: Option<String>,
    #[serde(alias = "Filter")]
    filter: Option<String>,
}

pub async fn emby_hourly_report(
    state: &Reports,
    q: EmbyFilteredWindowQuery,
) -> AppResult<BTreeMap<String, i64>> {
    let (_, _, filter) = q.stats_filter(state, EmbyReport::Breakdown)?;
    let report =
        emby_db::repo::playback_reporting::accumulate_hourly_heatmap(&state.pool, &filter).await?;
    Ok(report)
}

pub async fn emby_breakdown_report(
    state: &Reports,
    breakdown_type: String,
    q: EmbyFilteredWindowQuery,
) -> AppResult<Vec<Value>> {
    let dimension = BreakdownDimension::parse(&breakdown_type).ok_or_else(|| {
        AppError::ValidationError(format!(
            "Unsupported BreakdownType '{breakdown_type}'. Expected one of: ItemType, PlaybackMethod, ClientName, DeviceName, UserId"
        ))
    })?;
    let (_, _, filter) = q.stats_filter(state, EmbyReport::Breakdown)?;
    let rows =
        emby_db::repo::playback_reporting::query_breakdown(&state.pool, &filter, dimension).await?;
    let user_names = if dimension == BreakdownDimension::UserId {
        load_user_names(
            &state.pool,
            report_users(rows.iter().map(|r| r.label.as_str())),
        )
        .await?
    } else {
        HashMap::new()
    };

    let payload: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            let label = if dimension == BreakdownDimension::UserId {
                user_names
                    .get(&r.label)
                    .cloned()
                    .unwrap_or_else(|| "unknown".into())
            } else {
                r.label
            };
            json!({
                "label": label,
                "count": r.count,
                "time": r.time_secs,
            })
        })
        .collect();
    Ok(payload)
}

pub async fn emby_top_media_report(
    state: &Reports,
    q: EmbyFilteredWindowQuery,
    is_movies: bool,
) -> AppResult<Vec<Value>> {
    let (_, _, filter) = q.stats_filter(state, EmbyReport::TopMedia)?;
    let rows = if is_movies {
        emby_db::repo::playback_reporting::query_top_movies(&state.pool, &filter, None).await?
    } else {
        emby_db::repo::playback_reporting::query_top_tv_shows(&state.pool, &filter, None).await?
    };
    let payload: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "label": r.label,
                "count": r.count,
                "time": r.time_secs,
            })
        })
        .collect();
    Ok(payload)
}

pub async fn emby_user_activity(
    state: &Reports,
    q: EmbyFilteredWindowQuery,
) -> AppResult<Vec<Value>> {
    // Reference `ActivityRepository.GetUserReport` excludes UserList and does
    // not apply IgnoreSmallerThan.
    let (_, _, filter) = q.stats_filter(state, EmbyReport::UserActivity)?;
    let rows = emby_db::repo::playback_reporting::query_user_activity_summary(&state.pool, &filter)
        .await?;
    let users = load_user_lookup(
        &state.pool,
        &report_users(rows.iter().map(|r| r.user_id_raw.as_str())),
    )
    .await?;
    let now = Utc::now();

    let payload: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            let user = users.get(&r.user_id_raw);
            let user_name = user.map_or(r.user_name.as_str(), |(name, _)| name.as_str());
            let has_image = user.is_some_and(|(_, tag)| tag.is_some());
            let ago_secs = (now - r.latest_date).num_seconds().max(0);
            let last_seen = format_emby_duration_summary(ago_secs, "just now");
            let total_play_time = format_emby_duration_summary(r.total_time_secs, "< 1m");
            let item_id_num = r.latest_item_id.unwrap_or(0);
            json!({
                "latest_date": r.latest_date.to_rfc3339(),
                "user_id": r.user_id_raw,
                "total_count": r.total_count,
                "total_time": r.total_time_secs,
                "item_name": r.latest_item_name,
                "client_name": r.latest_device_name,
                "item_id": item_id_num,
                "user_name": user_name,
                "has_image": has_image,
                "last_seen": last_seen,
                "total_play_time": total_play_time,
            })
        })
        .collect();
    Ok(payload)
}

#[derive(Debug, Deserialize, Default)]
#[serde(default)]
pub struct EmbyUserPlaylistQuery {
    #[serde(alias = "UserId", alias = "UserID", alias = "userId")]
    user_id: Option<String>,
    #[serde(alias = "AggregateData", alias = "aggregateData")]
    aggregate_data: Option<bool>,
    #[serde(alias = "FilterName", alias = "filterName")]
    filter_name: Option<String>,
    #[serde(alias = "Days")]
    days: Option<i32>,
    #[serde(alias = "EndDate", alias = "endDate")]
    end_date: Option<String>,
    #[serde(alias = "Filter")]
    filter: Option<String>,
}

pub async fn emby_user_playlist(
    state: &Reports,
    q: EmbyUserPlaylistQuery,
) -> AppResult<Vec<Value>> {
    let (_, _, filter) = EmbyFilteredWindowQuery {
        days: q.days,
        end_date: q.end_date,
        user_id: q.user_id,
        filter: q.filter,
    }
    .stats_filter(state, EmbyReport::Playlist)?;
    let rows = emby_db::repo::playback_reporting::query_user_playlist(
        &state.pool,
        &filter,
        q.filter_name.as_deref(),
        q.aggregate_data.unwrap_or(false),
    )
    .await?;
    let users = load_user_lookup(
        &state.pool,
        &report_users(rows.iter().map(|r| r.user_id_raw.as_str())),
    )
    .await?;

    let payload: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            let user = users.get(&r.user_id_raw);
            let user_name = user.map_or("unknown", |(name, _)| name.as_str());
            let has_image = user.is_some_and(|(_, tag)| tag.is_some());
            let item_id_num = r.item_id.unwrap_or(0);
            json!({
                "date": r.play_date,
                "time": r.play_time,
                "user_id": r.user_id_raw,
                "item_name": r.item_name,
                "item_id": item_id_num,
                "item_type": r.item_type,
                "duration": r.duration_secs.to_string(),
                "remote_address": r.remote_address,
                "user_name": user_name,
                "user_has_image": has_image,
            })
        })
        .collect();
    Ok(payload)
}

#[derive(Debug, Deserialize, Default)]
#[serde(default)]
pub struct EmbyDayItemsQuery {
    #[serde(alias = "Filter")]
    filter: Option<String>,
}

pub async fn emby_user_day_items(
    state: &Reports,
    (user_id_raw, date_str): (String, String),
    q: EmbyDayItemsQuery,
) -> AppResult<Value> {
    let tz = server_local_tz_offset_mins();
    let day = parse_naive_date(Some(&date_str), today_in_offset(tz))?;
    let (start_utc, end_utc) = local_date_range_to_utc(day, day, tz)?;
    let normalized_uid = validated_user_id(&user_id_raw)?;
    let cfg = state.reports.get_config();
    let filter = PlaybackStatsFilter {
        start_utc: Some(start_utc),
        end_utc: Some(end_utc),
        tz_offset_mins: tz,
        user_id_raw: Some(normalized_uid.clone()),
        item_types: parse_csv_types(q.filter.as_deref()),
        min_duration_secs: cfg.effective_min_duration_secs(),
        exclude_ignored_users: false,
    };
    let rows =
        emby_db::repo::playback_reporting::query_user_day_items(&state.pool, &filter).await?;
    let users = load_user_lookup(
        &state.pool,
        &report_users(std::iter::once(normalized_uid.as_str())),
    )
    .await?;
    let user = users.get(&normalized_uid);
    let user_name = user.map_or("unknown", |(name, _)| name.as_str());
    let has_image = user.is_some_and(|(_, tag)| tag.is_some());

    let tz_delta = ChronoDuration::minutes(i64::from(tz));
    let activity: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            let local_started = r.started_at + tz_delta;
            json!({
                "Time": local_started.format("%H:%M").to_string(),
                "Id": r.item_id.map(|id| id.to_string()).unwrap_or_default(),
                "Name": r.item_name,
                "Type": r.item_type,
                "Client": r.client_name,
                "Method": r.playback_method,
                "Device": r.device_name,
                "Duration": r.net_duration_secs.to_string(),
                "RowId": r.id.to_string(),
                "RemoteAddress": r.remote_address,
            })
        })
        .collect();

    Ok(json!({
        "has_image": has_image,
        "user_name": user_name,
        "user_id": user_id_raw,
        "activity": activity,
    }))
}

pub async fn emby_user_list(state: &Reports) -> AppResult<Vec<Value>> {
    let users = emby_db::repo::users::list_names(&state.pool).await?;
    let ignored: HashSet<String> =
        emby_db::repo::playback_reporting::list_ignored_users(&state.pool)
            .await?
            .into_iter()
            .collect();
    let payload: Vec<Value> = users
        .into_iter()
        .map(|(id, name)| {
            let id = uuid_to_raw(id);
            let in_list = ignored.contains(&id);
            json!({
                "name": name,
                "id": id,
                "in_list": in_list,
            })
        })
        .collect();
    Ok(payload)
}

pub async fn emby_user_manage(state: &Reports, (action, id): (String, String)) -> AppResult<Value> {
    match action.trim().to_ascii_lowercase().as_str() {
        action @ ("add" | "remove") => {
            // Serialize this single statement with the dashboard's full-list replacement.
            let _guard = state.reports.settings_lock.lock().await;
            if action == "add" {
                emby_db::repo::playback_reporting::add_ignored_user(&state.pool, &id).await?;
            } else {
                emby_db::repo::playback_reporting::remove_ignored_user(&state.pool, &id).await?;
            }
            Ok(json!(1))
        }
        "remove_unknown" => {
            let removed =
                emby_db::repo::playback_reporting::delete_unknown_users(&state.pool).await?;
            Ok(json!(removed))
        }
        other => Err(AppError::ValidationError(format!(
            "Unsupported action '{other}'. Expected add, remove, or remove_unknown"
        ))),
    }
}

pub async fn emby_type_filter_list(state: &Reports) -> AppResult<Vec<String>> {
    let types = emby_db::repo::playback_reporting::query_type_filter_list(&state.pool).await?;
    Ok(types)
}

pub async fn emby_session_list(state: &Reports) -> AppResult<Vec<Value>> {
    let rows = state.updates.snapshot(&state.pool).await?;
    let ids = rows
        .iter()
        .filter_map(|s| s.user_id)
        .collect::<HashSet<_>>();
    let users = load_user_lookup(&state.pool, &Vec::from_iter(ids)).await?;
    let item_ids = rows
        .iter()
        .filter_map(|s| s.now_playing_item_id)
        .collect::<HashSet<_>>();
    let items_map =
        emby_db::repo::items::now_playing_titles(&state.pool, &Vec::from_iter(item_ids))
            .await?
            .into_iter()
            .map(|(id, name, kind, runtime)| {
                (
                    id,
                    json!({
                        "Id": id.to_string(), "Name": name, "Type": kind, "RunTimeTicks": runtime,
                    }),
                )
            })
            .collect::<HashMap<_, _>>();
    let now = Utc::now();

    let payload: Vec<Value> = rows
        .into_iter()
        .map(|s| {
            let user_id_raw = s.user_id.map(uuid_to_raw);
            let user = user_id_raw.as_ref().and_then(|id| users.get(id));
            let user_name = user.map_or("", |(name, _)| name.as_str());
            let image_tag = user.and_then(|(_, tag)| tag.as_deref());
            let now_playing = s.now_playing_item_id.and_then(|id| items_map.get(&id));
            let elapsed = (now - s.last_activity_date).num_seconds().max(0);
            let days = elapsed / 86_400;
            let hours = (elapsed % 86_400) / 3600;
            let mins = (elapsed % 3600) / 60;
            let secs = elapsed % 60;
            let last_active = format!("{days:02}.{hours:02}:{mins:02}:{secs:02}");
            let app_icon = s
                .capabilities
                .get("IconUrl")
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let play_state = crate::sessions::session_player_state(&s);
            let transcoding_info = Some(s.device_id.as_str())
                .filter(|d| !d.trim().is_empty())
                .and_then(|dev_id| {
                    let wanted_item = s.now_playing_item_id.map(|id| id.to_string());
                    state
                        .transcode_manager
                        .active_tasks
                        .iter()
                        .find(|entry| {
                            let task = entry.value();
                            task.device_id == dev_id
                                && wanted_item
                                    .as_deref()
                                    .is_none_or(|wanted| task.item_id == wanted)
                        })
                        .map(|entry| transcoding_info(&entry.value().plan))
                })
                .unwrap_or(Value::Null);
            json!({
                "TranscodingInfo": transcoding_info,
                "PlayState": play_state,
                "NowPlayingItem": now_playing,
                "device_name": s.device_name.unwrap_or_default(),
                "client_name": s.client_name.unwrap_or_default(),
                "app_icon": app_icon,
                "app_version": s.app_version.or(s.client_version).unwrap_or_default(),
                "has_user": s.user_id.is_some(),
                "user_id": user_id_raw.unwrap_or_default(),
                "user_name": user_name,
                "has_image": image_tag,
                "remote_address": s.remote_end_point.unwrap_or_default(),
                "last_active": last_active,
            })
        })
        .collect();
    Ok(payload)
}

// ── Linlang Admin UI `/Linlang/PlaybackStats/*` Handlers ────────

type AdminDateBounds = (
    Option<NaiveDate>,
    Option<NaiveDate>,
    Option<DateTime<Utc>>,
    Option<DateTime<Utc>>,
);

fn build_admin_date_bounds(days: Option<i32>, tz_offset_mins: i32) -> AppResult<AdminDateBounds> {
    let d = days.unwrap_or(30);
    if d <= 0 {
        return Ok((None, None, None, None));
    }
    let clamped = d.clamp(1, 3650);
    let to_date = today_in_offset(tz_offset_mins);
    let from_date = to_date - ChronoDuration::days(i64::from(clamped - 1));
    let (start_utc, end_utc) = local_date_range_to_utc(from_date, to_date, tz_offset_mins)?;
    Ok((
        Some(from_date),
        Some(to_date),
        Some(start_utc),
        Some(end_utc),
    ))
}

fn daily_trend(
    rows: Vec<DailyTotalRow>,
    from_date: Option<NaiveDate>,
    to_date: Option<NaiveDate>,
) -> Vec<PlaybackDailyPoint> {
    let (Some(mut day), Some(end)) = (from_date, to_date) else {
        return rows
            .into_iter()
            .map(|row| PlaybackDailyPoint {
                date: row.day,
                play_count: row.play_count,
                duration_secs: row.total_duration_secs,
            })
            .collect();
    };

    // Zero-fill missing days only for a finite window.
    let totals: HashMap<_, _> = rows
        .into_iter()
        .map(|row| (row.day, (row.play_count, row.total_duration_secs)))
        .collect();
    let mut points = Vec::new();
    while day <= end {
        let date = day.format("%Y-%m-%d").to_string();
        let (play_count, duration_secs) = totals.get(&date).copied().unwrap_or_default();
        points.push(PlaybackDailyPoint {
            date,
            play_count,
            duration_secs,
        });
        day += ChronoDuration::days(1);
    }
    points
}

async fn available_users(state: &Reports) -> AppResult<Vec<PlaybackStatsUserOption>> {
    let users = emby_db::repo::users::list_names(&state.pool).await?;
    Ok(users
        .into_iter()
        .map(|(id, name)| PlaybackStatsUserOption {
            id: uuid_to_raw(id),
            name,
        })
        .collect())
}

fn top_users(mut rows: Vec<UserActivitySummaryRow>) -> Vec<PlaybackUserRank> {
    rows.sort_by_key(|row| std::cmp::Reverse(row.total_time_secs));
    rows.into_iter()
        .take(10)
        .map(|row| PlaybackUserRank {
            user_id: row.user_id_raw,
            user_name: row.user_name,
            play_count: row.total_count,
            duration_secs: row.total_time_secs,
            last_played_at: row.latest_date,
            last_item_name: row.latest_item_name,
        })
        .collect()
}

fn transcoding_info(plan: &emby_media::playback::plan::PlaybackPlan) -> Value {
    json!({
        "IsVideoDirect": plan.video.is_copy(),
        "IsAudioDirect": plan.audio.is_copy(),
        "TranscodeReasons": [],
    })
}

fn breakdown(rows: Vec<BreakdownRow>) -> Vec<PlaybackBreakdownItem> {
    rows.into_iter()
        .take(10)
        .map(|row| PlaybackBreakdownItem {
            label: row.label,
            count: row.count,
            duration_secs: row.time_secs,
        })
        .collect()
}

fn media_ranking(rows: Vec<MediaRankingRow>) -> Vec<PlaybackMediaRank> {
    rows.into_iter()
        .map(|row| PlaybackMediaRank {
            label: row.label,
            item_id: row.item_id.map(|id| id.to_string()).unwrap_or_default(),
            count: row.count,
            duration_secs: row.time_secs,
        })
        .collect()
}

fn asset_bucket(row: AssetBucketRow) -> LibraryAssetBucket {
    LibraryAssetBucket {
        label: row.label,
        count: row.count,
    }
}

pub async fn admin_summary(
    state: &Reports,
    q: PlaybackStatsSummaryQuery,
) -> AppResult<PlaybackStatsSummary> {
    let tz = clamp_tz_offset_mins(q.tz_offset_minutes.unwrap_or(0));
    let (from_date, to_date, start_utc, end_utc) = build_admin_date_bounds(q.days, tz)?;
    let cfg = state.reports.get_config();
    let item_types = parse_csv_types(q.item_type.as_deref());
    let filter = PlaybackStatsFilter {
        start_utc,
        end_utc,
        tz_offset_mins: tz,
        user_id_raw: user_filter(q.user_id.as_deref())?,
        item_types: item_types.clone(),
        min_duration_secs: cfg.effective_min_duration_secs(),
        exclude_ignored_users: true,
    };

    let (
        totals,
        daily_raw,
        hourly_heatmap,
        top_movies,
        top_shows,
        user_rows,
        by_client,
        by_device,
        by_method,
        by_item_type,
        library_assets,
        available_types,
    ) = tokio::try_join!(
        emby_db::repo::playback_reporting::query_overview_totals(&state.pool, &filter),
        emby_db::repo::playback_reporting::query_daily_totals(&state.pool, &filter),
        emby_db::repo::playback_reporting::accumulate_hourly_heatmap(&state.pool, &filter),
        emby_db::repo::playback_reporting::query_top_movies(&state.pool, &filter, Some(10)),
        emby_db::repo::playback_reporting::query_top_tv_shows(&state.pool, &filter, Some(10)),
        emby_db::repo::playback_reporting::query_user_activity_summary_with_limit(
            &state.pool,
            &filter,
            Some(10),
        ),
        emby_db::repo::playback_reporting::query_breakdown_with_limit(
            &state.pool,
            &filter,
            BreakdownDimension::ClientName,
            Some(10),
        ),
        emby_db::repo::playback_reporting::query_breakdown_with_limit(
            &state.pool,
            &filter,
            BreakdownDimension::DeviceName,
            Some(10),
        ),
        emby_db::repo::playback_reporting::query_breakdown_with_limit(
            &state.pool,
            &filter,
            BreakdownDimension::PlaybackMethod,
            Some(10),
        ),
        emby_db::repo::playback_reporting::query_breakdown_with_limit(
            &state.pool,
            &filter,
            BreakdownDimension::ItemType,
            Some(10),
        ),
        state.reports.get_or_query_library_assets(&state.pool),
        emby_db::repo::playback_reporting::query_type_filter_list(&state.pool),
    )?;

    let daily_trend = daily_trend(daily_raw, from_date, to_date);
    let users = available_users(state).await?;

    // Hide Movie/Episode ranking sections only when user explicitly filtered
    // exclusively to an incompatible media type.
    let show_movies =
        item_types.is_empty() || item_types.iter().any(|t| t.eq_ignore_ascii_case("Movie"));
    let show_episodes =
        item_types.is_empty() || item_types.iter().any(|t| t.eq_ignore_ascii_case("Episode"));

    Ok(PlaybackStatsSummary {
        enabled: cfg.enabled,
        totals: PlaybackStatsTotals {
            total_plays: totals.total_plays,
            total_duration_secs: totals.total_duration_secs,
            active_users: totals.active_users,
            direct_play_count: totals.direct_play_count,
            direct_stream_count: totals.direct_stream_count,
            transcode_count: totals.transcode_count,
            other_method_count: totals.other_method_count,
        },
        daily_trend,
        hourly_heatmap,
        top_movies: if show_movies {
            media_ranking(top_movies)
        } else {
            Vec::new()
        },
        top_shows: if show_episodes {
            media_ranking(top_shows)
        } else {
            Vec::new()
        },
        top_users: top_users(user_rows),
        by_client: breakdown(by_client),
        by_device: breakdown(by_device),
        by_method: breakdown(by_method),
        by_item_type: breakdown(by_item_type),
        library_assets: LibraryAssetSummary {
            movie_count: library_assets.movie_count,
            series_count: library_assets.series_count,
            episode_count: library_assets.episode_count,
            total_runtime_ticks: library_assets.total_runtime_ticks,
            local_storage_bytes: library_assets.local_storage_bytes,
            by_resolution: library_assets
                .by_resolution
                .into_iter()
                .map(asset_bucket)
                .collect(),
            by_video_codec: library_assets
                .by_video_codec
                .into_iter()
                .map(asset_bucket)
                .collect(),
        },
        users,
        item_types: available_types,
    })
}

pub async fn admin_history(
    state: &Reports,
    q: PlaybackHistoryQuery,
) -> AppResult<PlaybackHistoryPage> {
    let tz = clamp_tz_offset_mins(q.tz_offset_minutes.unwrap_or(0));
    let (_, _, start_utc, end_utc) = build_admin_date_bounds(q.days, tz)?;
    let cfg = state.reports.get_config();
    let filter = PlaybackHistoryFilter {
        stats: PlaybackStatsFilter {
            start_utc,
            end_utc,
            tz_offset_mins: tz,
            user_id_raw: user_filter(q.user_id.as_deref())?,
            item_types: parse_csv_types(q.item_type.as_deref()),
            min_duration_secs: cfg.effective_min_duration_secs(),
            exclude_ignored_users: false,
        },
        search: q.search,
        client_name: q.client,
        device_name: q.device,
        remote_address: q.remote_address,
        start_index: q.start_index.unwrap_or(0).max(0),
        limit: q.limit.unwrap_or(30).clamp(1, 200),
    };
    let (rows, total) =
        emby_db::repo::playback_reporting::query_history_page(&state.pool, &filter).await?;
    let items = rows
        .into_iter()
        .map(|row| PlaybackHistoryEntry {
            id: row.id,
            started_at: row.started_at,
            user_id: row.user_id_raw,
            user_name: row.user_name,
            item_id: row.item_id.map(|id| id.to_string()).unwrap_or_default(),
            item_type: row.item_type,
            item_name: row.item_name,
            series_name: row.series_name,
            playback_method: row.playback_method,
            client_name: row.client_name,
            device_name: row.device_name,
            remote_address: row.remote_address,
            play_duration_secs: row.play_duration_secs,
            pause_duration_secs: row.pause_duration_secs,
            net_duration_secs: row.net_duration_secs,
        })
        .collect();
    Ok(PlaybackHistoryPage {
        items,
        total_record_count: total,
    })
}

pub async fn admin_delete_history_item(state: &Reports, id: i64) -> AppResult<()> {
    let deleted = emby_db::repo::playback_reporting::delete_activity(&state.pool, id).await?;
    if !deleted {
        return Err(AppError::NotFound(format!(
            "Playback activity record {id} not found"
        )));
    }
    Ok(())
}

fn settings_view(
    cfg: PlaybackReportingConfig,
    ignored_user_ids: Vec<String>,
    available_users: Option<Vec<PlaybackStatsUserOption>>,
) -> PlaybackStatsSettings {
    PlaybackStatsSettings {
        enabled: cfg.enabled,
        retention_days: cfg.retention_days,
        ignore_short_plays: cfg.ignore_short_plays,
        min_duration_secs: cfg.min_duration_secs,
        ignored_user_ids,
        available_users,
    }
}

pub async fn admin_get_settings(state: &Reports) -> AppResult<PlaybackStatsSettings> {
    let (cfg, ignored_user_ids) = {
        let _guard = state.reports.settings_lock.lock().await;
        let cfg = crate::playback_reporting::load_config(&state.pool).await?;
        let ignored = emby_db::repo::playback_reporting::list_ignored_users(&state.pool).await?;
        (cfg, ignored)
    };
    let users = available_users(state).await?;
    Ok(settings_view(cfg, ignored_user_ids, Some(users)))
}

pub async fn admin_update_settings(
    state: &Reports,
    body: UpdatePlaybackStatsSettingsPayload,
) -> AppResult<PlaybackStatsSettings> {
    let next = PlaybackReportingConfig {
        enabled: body.enabled,
        retention_days: body.retention_days,
        ignore_short_plays: body.ignore_short_plays,
        min_duration_secs: body.min_duration_secs,
    };
    let owner = state.clone();
    let (saved, ignored_user_ids) = state
        .jobs
        .run_owned(async move {
            owner
                .reports
                .save_settings(
                    &owner.pool,
                    next,
                    body.ignored_user_ids.as_deref(),
                    owner.queue.as_ref(),
                )
                .await
        })
        .await?;
    Ok(settings_view(saved, ignored_user_ids, None))
}

pub async fn admin_cleanup(
    state: &Reports,
    body: PlaybackStatsCleanupRequest,
) -> AppResult<PlaybackStatsCleanupResult> {
    let pool = &state.pool;
    let deleted = match body.mode.trim().to_ascii_lowercase().as_str() {
        "expired" => {
            let cfg = crate::playback_reporting::load_config(pool).await?;
            if cfg.retention_days <= 0 {
                0
            } else {
                let cutoff = Utc::now() - ChronoDuration::days(i64::from(cfg.retention_days));
                emby_db::repo::playback_reporting::delete_older_than_batched(
                    pool, cutoff, 1_000, None,
                )
                .await?
            }
        }
        "unknown_users" => emby_db::repo::playback_reporting::delete_unknown_users(pool).await?,
        other => {
            return Err(AppError::ValidationError(format!(
                "Unsupported cleanup mode '{other}'. Expected 'expired' or 'unknown_users'"
            )));
        }
    };
    Ok(PlaybackStatsCleanupResult {
        deleted_count: deleted,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn omitted_and_empty_user_filters_are_unscoped_but_malformed_ids_fail() -> AppResult<()> {
        assert_eq!(user_filter(None)?, None);
        assert_eq!(user_filter(Some(""))?, None);
        assert!(matches!(
            user_filter(Some("---")),
            Err(AppError::ValidationError(_))
        ));
        let user = Uuid::new_v4();
        assert_eq!(
            user_filter(Some(&user.to_string()))?,
            Some(uuid_to_raw(user))
        );
        Ok(())
    }

    #[test]
    fn session_reports_direct_video_and_encoded_audio_independently() {
        use emby_media::{
            command::TranscodeParams,
            playback::plan::{Output, PlaybackPlan},
        };
        let params = TranscodeParams::default();
        for output in [Output::Progressive, Output::Hls] {
            let info = transcoding_info(&PlaybackPlan::new(&params, output));
            assert_eq!(info["IsVideoDirect"], true);
            assert_eq!(info["IsAudioDirect"], false);
        }
    }

    #[test]
    fn admin_trend_fills_only_bounded_windows() -> Result<(), Box<dyn std::error::Error>> {
        let rows = vec![DailyTotalRow {
            day: "2024-03-01".into(),
            play_count: 2,
            total_duration_secs: 180,
        }];
        let from = "2024-02-29".parse::<NaiveDate>()?;
        let to = "2024-03-01".parse::<NaiveDate>()?;
        let point = json!({"Date": "2024-03-01", "PlayCount": 2, "DurationSecs": 180});
        assert_eq!(
            serde_json::to_value(daily_trend(rows.clone(), Some(from), Some(to)))?,
            json!([{"Date": "2024-02-29", "PlayCount": 0, "DurationSecs": 0}, point])
        );
        assert_eq!(
            serde_json::to_value(daily_trend(rows, None, None))?,
            json!([point])
        );
        Ok(())
    }

    #[test]
    fn admin_settings_distinguish_no_users_from_omitted_users() -> serde_json::Result<()> {
        let cfg = PlaybackReportingConfig::default();
        let get = serde_json::to_value(settings_view(cfg.clone(), vec![], Some(vec![])))?;
        let post = serde_json::to_value(settings_view(cfg, vec![], None))?;
        assert_eq!(get["AvailableUsers"], json!([]));
        assert!(post.get("AvailableUsers").is_none());
        assert_eq!(post["IgnoredUserIds"], json!([]));
        Ok(())
    }

    #[test]
    fn local_day_uses_next_midnight_as_exclusive_end() -> AppResult<()> {
        let day = parse_naive_date(Some("2024-02-29"), NaiveDate::MIN)?;
        let (start, end) = local_date_range_to_utc(day, day, 480)?;
        assert_eq!(start.to_rfc3339(), "2024-02-28T16:00:00+00:00");
        assert_eq!(end.to_rfc3339(), "2024-02-29T16:00:00+00:00");
        Ok(())
    }

    #[test]
    fn local_date_range_rejects_unrepresentable_utc_bounds() {
        for (day, offset) in [(NaiveDate::MAX, 0), (NaiveDate::MIN, 60)] {
            assert!(matches!(
                local_date_range_to_utc(day, day, offset),
                Err(AppError::ValidationError(_))
            ));
        }
    }
}
