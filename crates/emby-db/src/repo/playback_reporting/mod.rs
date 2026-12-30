//! PostgreSQL repository for Playback Reporting activity logs, exclusions,
//! Emby `/user_usage_stats/*` reports, Linlang admin analytics, and library
//! asset summaries.

mod analytics;
mod write;

pub use analytics::*;
pub use write::*;

use crate::error::{DbError, DbResult};
use chrono::{DateTime, Datelike, Duration as ChronoDuration, Timelike, Utc};
use sea_orm::{
    ActiveValue::{NotSet, Set},
    EntityTrait, FromQueryResult, QueryFilter, QueryOrder, QuerySelect, QueryTrait,
    sea_query::OnConflict,
};
use serde::Serialize;
use sqlx::PgPool;
use std::collections::BTreeMap;
use uuid::Uuid;

use crate::{
    entities::playback_reporting_ignored_users::{ActiveModel, Column, Entity as IgnoredUsers},
    orm::{col_ne_all, fetch_values, orm_db, orm_err},
    repo::escape_like,
};

pub const MIN_TZ_OFFSET_MINS: i32 = -720;
pub const MAX_TZ_OFFSET_MINS: i32 = 840;

pub fn clamp_tz_offset_mins(mins: i32) -> i32 {
    mins.clamp(MIN_TZ_OFFSET_MINS, MAX_TZ_OFFSET_MINS)
}

pub fn uuid_to_raw(id: Uuid) -> String {
    id.simple().to_string()
}

pub fn normalize_user_id_raw(raw: &str) -> String {
    let trimmed = raw.trim();
    if let Ok(uuid) = Uuid::parse_str(trimmed) {
        return uuid.simple().to_string();
    }
    trimmed.replace('-', "").to_ascii_lowercase()
}

/// Formats an item name according to Emby's PlaybackReporting convention:
/// Episodes use `"{SeriesName} - s{Season:02}e{Episode:02} - {EpisodeName}"`.
pub fn format_emby_item_name(
    item_type: &str,
    name: &str,
    series_name: Option<&str>,
    season_number: Option<i32>,
    episode_number: Option<i32>,
) -> String {
    if item_type == "Episode" {
        let series = series_name
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("Unknown Series");
        let season = season_number.unwrap_or(0).max(0);
        let episode = episode_number.unwrap_or(0).max(0);
        format!("{series} - s{season:02}e{episode:02} - {name}")
    } else {
        name.to_string()
    }
}

query_result! {
    #[derive(Debug, Clone)]
    pub struct PlaybackItemContext {
        pub item_id: i64,
        pub entity_id: i64,
        pub series_id: Option<i64>,
        pub series_name: Option<String>,
        pub item_type: String,
        pub item_name: String,
        pub season_number: Option<i32>,
        pub episode_number: Option<i32>,
        pub user_exists: bool,
        pub user_name: Option<String>,
        pub session_client_name: Option<String>,
        pub session_device_name: Option<String>,
        pub session_remote_address: Option<String>,
    }

    #[derive(FromQueryResult)]
    struct PlaybackItemContextQueryRow;
}

#[derive(Debug, Clone)]
pub struct NewPlaybackActivity {
    pub started_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub user_id: Option<Uuid>,
    pub user_id_raw: String,
    pub user_name_snapshot: String,
    pub item_id: Option<i64>,
    pub entity_id: Option<i64>,
    pub series_id: Option<i64>,
    pub series_name: Option<String>,
    pub item_type: String,
    pub item_name: String,
    pub playback_method: String,
    pub transcode_reasons: String,
    pub client_name: String,
    pub device_id: String,
    pub device_name: String,
    pub remote_address: String,
    pub play_duration_secs: i32,
    pub pause_duration_secs: i32,
}

query_result! {
    #[derive(Debug, Clone)]
    pub struct PlaybackActivityRow {
        pub id: i64,
        pub started_at: DateTime<Utc>,
        pub updated_at: DateTime<Utc>,
        pub user_id: Option<Uuid>,
        pub user_id_raw: String,
        pub user_name: String,
        pub item_id: Option<i64>,
        pub entity_id: Option<i64>,
        pub series_id: Option<i64>,
        pub series_name: Option<String>,
        pub item_type: String,
        pub item_name: String,
        pub playback_method: String,
        pub transcode_reasons: String,
        pub client_name: String,
        pub device_id: String,
        pub device_name: String,
        pub remote_address: String,
        pub play_duration_secs: i32,
        pub pause_duration_secs: i32,
        pub net_duration_secs: i32,
    }

    #[derive(FromQueryResult)]
    struct PlaybackActivityQueryRow;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BreakdownDimension {
    ItemType,
    PlaybackMethod,
    ClientName,
    DeviceName,
    UserId,
}

impl BreakdownDimension {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "itemtype" => Some(Self::ItemType),
            "playbackmethod" => Some(Self::PlaybackMethod),
            "clientname" => Some(Self::ClientName),
            "devicename" => Some(Self::DeviceName),
            "userid" => Some(Self::UserId),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct PlaybackStatsFilter {
    pub start_utc: Option<DateTime<Utc>>,
    pub end_utc: Option<DateTime<Utc>>,
    pub tz_offset_mins: i32,
    pub user_id_raw: Option<String>,
    pub item_types: Vec<String>,
    pub min_duration_secs: i32,
    pub exclude_ignored_users: bool,
}

#[derive(Debug, Clone, Default)]
pub struct PlaybackHistoryFilter {
    pub stats: PlaybackStatsFilter,
    pub search: Option<String>,
    pub client_name: Option<String>,
    pub device_name: Option<String>,
    pub remote_address: Option<String>,
    pub start_index: i64,
    pub limit: i64,
}

query_result! {
    #[derive(Debug, Clone, Default)]
    pub struct PlaybackOverviewTotals {
        pub total_plays: i64,
        pub total_duration_secs: i64,
        pub active_users: i64,
        pub direct_play_count: i64,
        pub direct_stream_count: i64,
        pub transcode_count: i64,
        pub other_method_count: i64,
    }

    #[derive(FromQueryResult)]
    struct PlaybackOverviewTotalsQueryRow;
}

query_result! {
    #[derive(Debug, Clone)]
    pub struct DailyTotalRow {
        pub day: String,
        pub play_count: i64,
        pub total_duration_secs: i64,
    }

    #[derive(FromQueryResult)]
    struct DailyTotalQueryRow;
}

query_result! {
    #[derive(Debug, Clone)]
    pub struct DailyUserUsageRow {
        pub user_id_raw: String,
        pub day: String,
        pub value: i64,
    }

    #[derive(FromQueryResult)]
    struct DailyUserUsageQueryRow;
}

query_result! {
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct BreakdownRow {
        pub label: String,
        pub count: i64,
        pub time_secs: i64,
    }

    #[derive(FromQueryResult)]
    struct BreakdownQueryRow;
}

query_result! {
    #[derive(Debug, Clone)]
    pub struct MediaRankingRow {
        pub label: String,
        pub item_id: Option<i64>,
        pub count: i64,
        pub time_secs: i64,
    }

    #[derive(FromQueryResult)]
    struct MediaRankingQueryRow;
}

query_result! {
    #[derive(Debug, Clone)]
    pub struct UserActivitySummaryRow {
        pub user_id_raw: String,
        pub user_name: String,
        pub latest_date: DateTime<Utc>,
        pub total_count: i64,
        pub total_time_secs: i64,
        pub latest_item_name: String,
        pub latest_device_name: String,
        pub latest_item_id: Option<i64>,
    }

    #[derive(FromQueryResult)]
    struct UserActivitySummaryQueryRow;
}

query_result! {
    #[derive(Debug, Clone)]
    pub struct UserPlaylistRow {
        pub play_date: String,
        pub play_time: String,
        pub user_id_raw: String,
        pub item_name: String,
        pub item_id: Option<i64>,
        pub item_type: String,
        pub duration_secs: i64,
        pub remote_address: String,
    }

    #[derive(FromQueryResult)]
    struct UserPlaylistQueryRow;
}

#[derive(Debug, Clone)]
pub struct AssetBucketRow {
    pub label: String,
    pub count: i64,
}

#[derive(Debug, Clone, Default)]
pub struct LibraryAssetStats {
    pub movie_count: i64,
    pub series_count: i64,
    pub episode_count: i64,
    pub total_runtime_ticks: i64,
    pub local_storage_bytes: i64,
    pub by_resolution: Vec<AssetBucketRow>,
    pub by_video_codec: Vec<AssetBucketRow>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ImportedPlaybackActivity {
    pub source_import_key: String,
    pub started_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub user_id: Uuid,
    pub user_id_raw: String,
    pub user_name_snapshot: String,
    pub item_id: Option<i64>,
    pub entity_id: Option<i64>,
    pub series_id: Option<i64>,
    pub series_name: Option<String>,
    pub item_type: String,
    pub item_name: String,
    pub playback_method: String,
    pub remote_address: String,
    pub play_duration_secs: i32,
}

#[derive(Debug, Clone, Default)]
pub struct ImportPlaybackHistoryResult {
    pub inserted: usize,
    pub updated: usize,
    pub unchanged: usize,
    pub conflict_skipped: usize,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ActivityDurationUpdate {
    pub id: i64,
    pub play_duration_secs: i32,
    pub pause_duration_secs: i32,
    pub playback_method: Option<String>,
    pub updated_at: DateTime<Utc>,
}

// Each target row must join at most once. For equal timestamps the last
// observation in the batch wins, as in the original sequential updates.
fn latest_activity_updates(
    updates: &[ActivityDurationUpdate],
) -> BTreeMap<i64, &ActivityDurationUpdate> {
    let mut latest = BTreeMap::new();
    for update in updates {
        let current = latest.entry(update.id).or_insert(update);
        if update.updated_at >= current.updated_at {
            *current = update;
        }
    }
    latest
}

/// Distributes a continuous net watch duration starting at `started_at` (UTC)
/// across local `"{dow}-{HH}"` hourly buckets (matching Emby PlaybackReporting
/// semantics: `0 = Sunday .. 6 = Saturday`).
pub fn add_duration_to_hourly_buckets(
    buckets: &mut BTreeMap<String, i64>,
    started_at_utc: DateTime<Utc>,
    net_secs: i64,
    tz_offset_mins: i32,
) {
    let mut remaining = net_secs.max(0);
    if remaining == 0 {
        return;
    }
    let offset = ChronoDuration::minutes(i64::from(clamp_tz_offset_mins(tz_offset_mins)));
    let mut cursor = (started_at_utc + offset).naive_utc();
    let mut secs_left_in_hour =
        3600 - (i64::from(cursor.minute()) * 60 + i64::from(cursor.second()));
    if secs_left_in_hour <= 0 {
        secs_left_in_hour = 3600;
    }

    while remaining > 0 {
        let dow = cursor.weekday().num_days_from_sunday();
        let hour = cursor.hour();
        let key = format!("{dow}-{hour:02}");
        let chunk = remaining.min(secs_left_in_hour);
        *buckets.entry(key).or_insert(0) += chunk;
        remaining -= chunk;
        cursor += ChronoDuration::seconds(secs_left_in_hour);
        secs_left_in_hour = 3600;
    }
}

fn build_playlist_name_like_pattern(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let has_wildcard = trimmed.contains('*');
    let converted = escape_like(trimmed).replace('*', "%");
    Some(if has_wildcard {
        converted
    } else {
        format!("%{converted}%")
    })
}

// ── Ignored Users (Emby `UserList`) ─────────────────────────────

pub async fn list_ignored_users(pool: &PgPool) -> DbResult<Vec<String>> {
    ignored_users_on(&orm_db(pool)).await
}

pub async fn list_ignored_users_tx(tx: &crate::DbTransaction) -> DbResult<Vec<String>> {
    ignored_users_on(tx.conn()).await
}

async fn ignored_users_on(conn: &impl sea_orm::ConnectionTrait) -> DbResult<Vec<String>> {
    let query = IgnoredUsers::find()
        .select_only()
        .column(Column::UserIdRaw)
        .order_by_asc(Column::UserIdRaw);
    fetch_values(conn, query.as_query()).await
}

pub fn validated_user_id(raw: &str) -> DbResult<String> {
    let normalized = normalize_user_id_raw(raw);
    if normalized.is_empty() {
        return Err(DbError::ValidationError("Invalid user ID".into()));
    }
    Ok(normalized)
}

pub async fn add_ignored_user(pool: &PgPool, user_id_raw: &str) -> DbResult<()> {
    IgnoredUsers::insert(ActiveModel {
        user_id_raw: Set(validated_user_id(user_id_raw)?),
        created_at: NotSet,
    })
    .on_conflict(
        OnConflict::column(Column::UserIdRaw)
            .do_nothing()
            .to_owned(),
    )
    .exec_without_returning(&orm_db(pool))
    .await
    .map_err(orm_err)?;
    Ok(())
}

pub async fn remove_ignored_user(pool: &PgPool, user_id_raw: &str) -> DbResult<()> {
    IgnoredUsers::delete_by_id(validated_user_id(user_id_raw)?)
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(())
}

pub async fn replace_ignored_users_tx(
    tx: &crate::DbTransaction,
    user_ids: &[String],
) -> DbResult<Vec<String>> {
    // Legacy lists allow blank separators. Only an explicitly empty list clears all exclusions.
    let mut normalized = user_ids
        .iter()
        .filter(|id| !id.trim().is_empty())
        .map(|id| validated_user_id(id))
        .collect::<DbResult<Vec<_>>>()?;
    if !user_ids.is_empty() && normalized.is_empty() {
        return Err(DbError::ValidationError("Invalid ignored user list".into()));
    }
    normalized.sort();
    normalized.dedup();

    // Keep membership timestamps for unchanged users. <> ALL('{}') clears the list.
    IgnoredUsers::delete_many()
        .filter(col_ne_all(Column::UserIdRaw, normalized.clone()))
        .exec(tx.conn())
        .await
        .map_err(orm_err)?;
    if !normalized.is_empty() {
        let models = normalized.iter().map(|raw| ActiveModel {
            user_id_raw: Set(raw.clone()),
            created_at: NotSet,
        });
        IgnoredUsers::insert_many(models)
            .on_conflict(
                OnConflict::column(Column::UserIdRaw)
                    .do_nothing()
                    .to_owned(),
            )
            .exec_without_returning(tx.conn())
            .await
            .map_err(orm_err)?;
    }
    Ok(normalized)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[tokio::test]
    async fn excluded_rankings_never_acquire_a_connection() {
        let pool = PgPool::connect_lazy("postgres://localhost/unused").unwrap();
        pool.close().await;
        let mut filter = PlaybackStatsFilter {
            item_types: vec!["Movie".into()],
            ..Default::default()
        };
        assert!(
            query_top_tv_shows(&pool, &filter, Some(10))
                .await
                .unwrap()
                .is_empty()
        );
        filter.item_types = vec!["Episode".into(), "Audio".into()];
        assert!(
            query_top_movies(&pool, &filter, Some(10))
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn activity_batch_orders_ids_and_keeps_latest_observation_then_last_tie() {
        let now = Utc::now();
        let update = |id, play_duration_secs, updated_at| ActivityDurationUpdate {
            id,
            play_duration_secs,
            pause_duration_secs: 0,
            playback_method: None,
            updated_at,
        };
        let updates = [
            update(9, 12, now),
            update(3, 8, now),
            update(9, 2, now - ChronoDuration::seconds(1)),
            update(3, 11, now),
        ];
        let latest = latest_activity_updates(&updates);
        assert_eq!(latest.keys().copied().collect::<Vec<_>>(), [3, 9]);
        assert_eq!(latest[&3].play_duration_secs, 11);
        assert_eq!(latest[&9].play_duration_secs, 12);
    }

    #[test]
    fn formats_episode_and_movie_names_matching_emby_convention() {
        assert_eq!(
            format_emby_item_name("Episode", "Pilot", Some("Breaking Bad"), Some(1), Some(1)),
            "Breaking Bad - s01e01 - Pilot"
        );
        assert_eq!(
            format_emby_item_name(
                "Episode",
                "Ambush",
                Some("Star Wars - The Clone Wars"),
                Some(1),
                Some(1)
            ),
            "Star Wars - The Clone Wars - s01e01 - Ambush"
        );
        assert_eq!(
            format_emby_item_name("Movie", "Inception", None, None, None),
            "Inception"
        );
    }

    #[test]
    fn hourly_bucket_splitter_handles_cross_midnight_and_timezone_offset() {
        let mut buckets = BTreeMap::new();
        // Saturday 2026-12-19 14:30:00 UTC == 22:30:00 UTC+8 (Saturday dow=6).
        // Watching 7200s (2h): 30m in 6-22, 60m in 6-23, 30m in 0-00 (Sunday!).
        let start = Utc.with_ymd_and_hms(2026, 12, 19, 14, 30, 0).unwrap();
        add_duration_to_hourly_buckets(&mut buckets, start, 7200, 480);

        assert_eq!(buckets.get("6-22"), Some(&1800));
        assert_eq!(buckets.get("6-23"), Some(&3600));
        assert_eq!(buckets.get("0-00"), Some(&1800));
        assert_eq!(buckets.values().sum::<i64>(), 7200);
    }

    #[test]
    fn normalizes_user_ids_and_validates_breakdown_dimensions() {
        let uid = Uuid::new_v4();
        assert_eq!(
            normalize_user_id_raw(&uid.to_string()),
            uid.simple().to_string()
        );
        assert_eq!(
            normalize_user_id_raw(&uid.simple().to_string().to_uppercase()),
            uid.simple().to_string()
        );
        assert_eq!(
            BreakdownDimension::parse("PlaybackMethod"),
            Some(BreakdownDimension::PlaybackMethod)
        );
        assert_eq!(
            BreakdownDimension::parse("userid"),
            Some(BreakdownDimension::UserId)
        );
        assert_eq!(BreakdownDimension::parse("DROP TABLE"), None);
    }

    #[test]
    fn playlist_name_like_pattern_preserves_substring_search_for_literal_percent_and_wildcards() {
        assert_eq!(
            build_playlist_name_like_pattern("100%").as_deref(),
            Some("%100\\%%")
        );
        assert_eq!(
            build_playlist_name_like_pattern("100%*").as_deref(),
            Some("100\\%%")
        );
        assert_eq!(
            build_playlist_name_like_pattern("a_b\\c").as_deref(),
            Some("%a\\_b\\\\c%")
        );
        assert_eq!(
            build_playlist_name_like_pattern("*Interstellar*").as_deref(),
            Some("%Interstellar%")
        );
        assert_eq!(build_playlist_name_like_pattern("   "), None);
    }
}
