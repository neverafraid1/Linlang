use std::collections::BTreeMap;

use crate::error::DbResult;
use chrono::{DateTime, Utc};
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DbBackend, EntityTrait, ExprTrait, FromQueryResult,
    JoinType, QueryFilter, QueryOrder, QuerySelect, QueryTrait, RelationTrait, Select, Statement,
    TransactionTrait,
    sea_query::{
        Alias, Asterisk, Expr, Func, PostgresQueryBuilder, Query, extension::postgres::PgExpr,
    },
};
use sqlx::PgPool;

use super::{
    AssetBucketRow, BreakdownDimension, BreakdownRow, DailyTotalRow, DailyUserUsageRow,
    LibraryAssetStats, MediaRankingRow, PlaybackActivityRow, PlaybackHistoryFilter,
    PlaybackOverviewTotals, PlaybackStatsFilter, UserActivitySummaryRow, UserPlaylistRow,
    add_duration_to_hourly_buckets, build_playlist_name_like_pattern, clamp_tz_offset_mins,
};
use crate::{
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities, Relation as EntRel},
        media_versions::{Column as VerCol, Entity as MediaVersions},
        playback_activity::{Column, Entity as PlaybackActivity, Relation},
        playback_reporting_ignored_users::{Column as IgnoredCol, Entity as IgnoredUsers},
        users::Column as UserCol,
    },
    orm::{
        col_in_scope, fetch_all, fetch_optional_value, fetch_rows, fetch_values, orm_db, orm_err,
    },
    repo::{escape_like_substring, pagination::derived_total_from_page},
};

fn net_seconds() -> Expr {
    Func::greatest([
        Column::PlayDurationSecs
            .into_expr()
            .sub(Column::PauseDurationSecs.into_expr()),
        Expr::val(0),
    ])
    .into()
}

fn total_seconds() -> Expr {
    Func::sum(net_seconds()).if_null(0_i64)
}

fn count_rows() -> Expr {
    Func::count(Expr::col(Asterisk)).into()
}

fn local_time(tz: i32, format: &'static str) -> Expr {
    Expr::cust_with_exprs(
        "TO_CHAR(($1 AT TIME ZONE 'UTC') + make_interval(mins => $2), $3)",
        [
            Column::StartedAt.into_expr(),
            Expr::val(clamp_tz_offset_mins(tz)),
            Expr::val(format),
        ],
    )
}

fn stats_filter_condition(filter: &PlaybackStatsFilter) -> Condition {
    let mut condition = Condition::all();
    if let Some(start) = filter.start_utc {
        condition = condition.add(Column::StartedAt.gte(start));
    }
    if let Some(end) = filter.end_utc {
        condition = condition.add(Column::StartedAt.lt(end));
    }
    if let Some(uid) = filter.user_id_raw.as_deref() {
        condition = condition.add(Column::UserIdRaw.eq(uid));
    }
    if !filter.item_types.is_empty() {
        condition = condition.add(col_in_scope(
            Column::ItemType,
            filter.item_types.iter().cloned(),
        ));
    }
    if filter.min_duration_secs > 0 {
        condition = condition.add(net_seconds().gte(filter.min_duration_secs));
    }
    if filter.exclude_ignored_users {
        let ignored = Query::select()
            .expr(Expr::val(1))
            .from(IgnoredUsers)
            .and_where(
                IgnoredCol::UserIdRaw
                    .into_expr()
                    .equals((PlaybackActivity, Column::UserIdRaw)),
            )
            .to_owned();
        condition = condition.add(Expr::not_exists(ignored));
    }
    condition
}

fn filtered_activity(filter: &PlaybackStatsFilter) -> Select<PlaybackActivity> {
    PlaybackActivity::find()
        .select_only()
        .filter(stats_filter_condition(filter))
}

pub async fn query_overview_totals(
    pool: &PgPool,
    filter: &PlaybackStatsFilter,
) -> DbResult<PlaybackOverviewTotals> {
    let count_method =
        |condition: Expr| -> Expr { Func::count(Expr::col(Asterisk)).filter(condition).into() };
    let method = Column::PlaybackMethod;
    let other = method
        .is_not_in(["DirectPlay", "DirectStream"])
        .and(method.not_like("Transcode%"));
    let row = filtered_activity(filter)
        .column_as(count_rows(), "total_plays")
        .column_as(total_seconds(), "total_duration_secs")
        .column_as(
            Column::UserIdRaw.into_expr().count_distinct(),
            "active_users",
        )
        .column_as(count_method(method.eq("DirectPlay")), "direct_play_count")
        .column_as(
            count_method(method.eq("DirectStream")),
            "direct_stream_count",
        )
        .column_as(count_method(method.like("Transcode%")), "transcode_count")
        .column_as(count_method(other), "other_method_count")
        .into_model::<super::PlaybackOverviewTotalsQueryRow>()
        .one(&orm_db(pool))
        .await
        .map(|row| row.map(PlaybackOverviewTotals::from))
        .map_err(orm_err)?;
    Ok(row.unwrap_or_default())
}

pub async fn query_daily_totals(
    pool: &PgPool,
    filter: &PlaybackStatsFilter,
) -> DbResult<Vec<DailyTotalRow>> {
    filtered_activity(filter)
        .column_as(local_time(filter.tz_offset_mins, "YYYY-MM-DD"), "day")
        .column_as(count_rows(), "play_count")
        .column_as(total_seconds(), "total_duration_secs")
        .group_by(Expr::col(Alias::new("day")))
        .order_by_asc(Expr::col(Alias::new("day")))
        .into_model::<super::DailyTotalQueryRow>()
        .all(&orm_db(pool))
        .await
        .map(|rows| rows.into_iter().map(Into::into).collect())
        .map_err(orm_err)
}

pub async fn query_daily_user_usage(
    pool: &PgPool,
    filter: &PlaybackStatsFilter,
    count_mode: bool,
) -> DbResult<Vec<DailyUserUsageRow>> {
    let user = Expr::cust_with_expr(
        "COALESCE(NULLIF($1, ''), 'unknown')",
        Column::UserIdRaw.into_expr(),
    );
    let value = if count_mode {
        count_rows()
    } else {
        total_seconds()
    };
    filtered_activity(filter)
        .column_as(user, "user_id_raw")
        .column_as(local_time(filter.tz_offset_mins, "YYYY-MM-DD"), "day")
        .column_as(value, "value")
        .group_by(Column::UserIdRaw)
        .group_by(Expr::col(Alias::new("day")))
        .order_by_asc(Expr::col(Alias::new("user_id_raw")))
        .order_by_asc(Expr::col(Alias::new("day")))
        .into_model::<super::DailyUserUsageQueryRow>()
        .all(&orm_db(pool))
        .await
        .map(|rows| rows.into_iter().map(Into::into).collect())
        .map_err(orm_err)
}

#[derive(FromQueryResult)]
struct HeatmapRow {
    started_at: DateTime<Utc>,
    net_secs: i32,
}

/// Stream a single snapshot in fixed-size batches. The transaction owns the
/// non-holdable PostgreSQL cursor, including cleanup on cancellation.
pub async fn accumulate_hourly_heatmap(
    pool: &PgPool,
    filter: &PlaybackStatsFilter,
) -> DbResult<BTreeMap<String, i64>> {
    let tz = clamp_tz_offset_mins(filter.tz_offset_mins);
    let mut buckets = BTreeMap::new();
    for day in 0..7 {
        for hour in 0..24 {
            buckets.insert(format!("{day}-{hour:02}"), 0i64);
        }
    }

    let (sql, values) = filtered_activity(filter)
        .column(Column::StartedAt)
        .column_as(net_seconds(), "net_secs")
        .into_query()
        .build(PostgresQueryBuilder);
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    // arch-guard: allow-raw-sql(PG cursor streams one filtered snapshot without the optional SeaORM stream feature)
    let declare = Statement::from_sql_and_values(
        DbBackend::Postgres,
        format!("DECLARE playback_heatmap NO SCROLL CURSOR FOR {sql}"),
        values,
    );
    tx.execute_raw(declare).await.map_err(orm_err)?;
    const BATCH: usize = 16_384;
    // arch-guard: allow-raw-sql(PG FETCH bounds heatmap memory independently of history size)
    let fetch = Statement::from_string(
        DbBackend::Postgres,
        format!("FETCH FORWARD {BATCH} FROM playback_heatmap"),
    );
    loop {
        let rows = fetch_all::<HeatmapRow>(&tx, fetch.clone()).await?;
        let done = rows.len() < BATCH;
        for row in rows {
            add_duration_to_hourly_buckets(
                &mut buckets,
                row.started_at,
                i64::from(row.net_secs),
                tz,
            );
        }
        if done {
            break;
        }
    }
    tx.commit().await.map_err(orm_err)?;
    Ok(buckets)
}

impl BreakdownDimension {
    fn column_expr(self) -> Expr {
        let with_fallback = |col: Column| {
            Expr::cust_with_expr("COALESCE(NULLIF($1, ''), 'Unknown')", col.into_expr())
        };
        match self {
            Self::ItemType => Column::ItemType.into_expr(),
            Self::PlaybackMethod => Column::PlaybackMethod.into_expr(),
            Self::ClientName => with_fallback(Column::ClientName),
            Self::DeviceName => with_fallback(Column::DeviceName),
            Self::UserId => Column::UserIdRaw.into_expr(),
        }
    }
}

pub async fn query_breakdown(
    pool: &PgPool,
    filter: &PlaybackStatsFilter,
    dimension: BreakdownDimension,
) -> DbResult<Vec<BreakdownRow>> {
    query_breakdown_with_limit(pool, filter, dimension, None).await
}

pub async fn query_breakdown_with_limit(
    pool: &PgPool,
    filter: &PlaybackStatsFilter,
    dimension: BreakdownDimension,
    limit: Option<i64>,
) -> DbResult<Vec<BreakdownRow>> {
    filtered_activity(filter)
        .column_as(dimension.column_expr(), "label")
        .column_as(count_rows(), "count")
        .column_as(total_seconds(), "time_secs")
        .group_by(Expr::col(Alias::new("label")))
        .order_by_desc(Expr::col(Alias::new("time_secs")))
        .order_by_desc(Expr::col(Alias::new("count")))
        .order_by_asc(Expr::col(Alias::new("label")))
        .limit(limit.map(|n| Ord::max(n, 0) as u64))
        .into_model::<super::BreakdownQueryRow>()
        .all(&orm_db(pool))
        .await
        .map(|rows| rows.into_iter().map(Into::into).collect())
        .map_err(orm_err)
}

#[derive(Default)]
pub struct SummaryBreakdowns {
    pub by_client: Vec<BreakdownRow>,
    pub by_device: Vec<BreakdownRow>,
    pub by_method: Vec<BreakdownRow>,
    pub by_item_type: Vec<BreakdownRow>,
}

/// Rank the four dashboard dimensions independently over the same filtered
/// activities. The individual Emby reports still request just one dimension.
pub async fn query_summary_breakdowns(
    pool: &PgPool,
    filter: &PlaybackStatsFilter,
    limit: i64,
) -> DbResult<SummaryBreakdowns> {
    #[derive(FromQueryResult)]
    struct Ranked {
        dimension: String,
        #[sea_orm(nested)]
        row: super::BreakdownQueryRow,
    }
    let (filtered, mut values) = filtered_activity(filter)
        .column_as(BreakdownDimension::ClientName.column_expr(), "client")
        .column_as(BreakdownDimension::DeviceName.column_expr(), "device")
        .column_as(BreakdownDimension::PlaybackMethod.column_expr(), "method")
        .column_as(BreakdownDimension::ItemType.column_expr(), "kind")
        .column_as(net_seconds(), "net_secs")
        .into_query()
        .build(PostgresQueryBuilder);
    values.0.push(limit.into());
    // All four labels are non-null. Each grouping set keeps exactly one.
    let sql = format!(
        r#"WITH grouped AS (
               SELECT CASE WHEN client IS NOT NULL THEN 'client'
                           WHEN device IS NOT NULL THEN 'device'
                           WHEN method IS NOT NULL THEN 'method'
                           ELSE 'kind' END AS dimension,
                      COALESCE(client, device, method, kind) AS label,
                      COUNT(*) AS count, SUM(net_secs) AS time_secs
                 FROM ({filtered}) AS activities
                GROUP BY GROUPING SETS ((client), (device), (method), (kind))
           ), ranked AS (
               SELECT *, ROW_NUMBER() OVER (
                   PARTITION BY dimension ORDER BY time_secs DESC, count DESC, label
               ) AS position
               FROM grouped
           )
           SELECT dimension, label, count, time_secs
             FROM ranked WHERE position <= ${} ORDER BY dimension, position"#,
        values.0.len()
    );
    // arch-guard: allow-raw-sql(PG GROUPING SETS and window ranking share a single filtered scan across dashboard dimensions)
    let stmt = Statement::from_sql_and_values(DbBackend::Postgres, sql, values);
    let mut groups = SummaryBreakdowns::default();
    for ranked in fetch_all::<Ranked>(&orm_db(pool), stmt).await? {
        let group = match ranked.dimension.as_str() {
            "client" => &mut groups.by_client,
            "device" => &mut groups.by_device,
            "method" => &mut groups.by_method,
            "kind" => &mut groups.by_item_type,
            _ => {
                return Err(crate::DbError::InternalError(
                    "Unknown playback dimension".into(),
                ));
            }
        };
        group.push(ranked.row.into());
    }
    Ok(groups)
}

// Build the inner SELECT with the same bound filters as every other report.
// PostgreSQL treats a NULL LIMIT as unlimited.
fn ranking_statement(
    filtered: Select<PlaybackActivity>,
    ranking: &str,
    limit: Option<i64>,
) -> Statement {
    let (sql, mut values) = filtered.into_query().build(PostgresQueryBuilder);
    values.0.push(limit.into());
    let sql = format!(
        "WITH filtered AS ({sql}), {ranking} LIMIT ${}",
        values.0.len()
    );
    // arch-guard: allow-raw-sql(PG grouped and DISTINCT ON CTEs share a filtered relation for totals and latest metadata)
    Statement::from_sql_and_values(DbBackend::Postgres, sql, values)
}

async fn query_top_media_ranking(
    pool: &PgPool,
    filter: &PlaybackStatsFilter,
    limit: Option<i64>,
    item_type: &str,
    group_id: Column,
    label: Expr,
) -> DbResult<Vec<MediaRankingRow>> {
    // The ranking's type and the caller's item filter are intersected in SQL.
    if !filter.item_types.is_empty() && filter.item_types.iter().all(|kind| kind != item_type) {
        return Ok(Vec::new());
    }
    let group_key = Expr::cust_with_exprs(
        "COALESCE('id:' || $1::text, 'name:' || $2)",
        [group_id.into_expr(), label.clone()],
    );
    let filtered = filtered_activity(filter)
        .column_as(group_key, "group_key")
        .column_as(label, "media_label")
        .columns([Column::ItemId, Column::StartedAt, Column::Id])
        .column_as(net_seconds(), "net_secs")
        .filter(Column::ItemType.eq(item_type));
    let stmt = ranking_statement(
        filtered,
        r#"grouped AS (
               SELECT group_key, COUNT(*) AS count, SUM(net_secs) AS time_secs
               FROM filtered
               GROUP BY group_key
           ),
           latest_meta AS (
               SELECT DISTINCT ON (group_key) group_key, media_label, item_id
               FROM filtered
               ORDER BY group_key, started_at DESC, id DESC
           )
           SELECT m.media_label AS label, m.item_id, g.count, g.time_secs
           FROM grouped g
           JOIN latest_meta m ON m.group_key = g.group_key
           ORDER BY g.time_secs DESC, g.count DESC, m.media_label ASC, g.group_key"#,
        limit.map(|n| Ord::max(n, 1)),
    );
    let rows = fetch_all::<super::MediaRankingQueryRow>(&orm_db(pool), stmt).await?;
    Ok(rows.into_iter().map(Into::into).collect())
}

pub async fn query_top_movies(
    pool: &PgPool,
    filter: &PlaybackStatsFilter,
    limit: Option<i64>,
) -> DbResult<Vec<MediaRankingRow>> {
    query_top_media_ranking(
        pool,
        filter,
        limit,
        "Movie",
        Column::EntityId,
        Column::ItemName.into_expr(),
    )
    .await
}

pub async fn query_top_tv_shows(
    pool: &PgPool,
    filter: &PlaybackStatsFilter,
    limit: Option<i64>,
) -> DbResult<Vec<MediaRankingRow>> {
    // Strip the episode suffix first to preserve hyphens in the series title.
    let label = Expr::cust_with_exprs(
        r#"COALESCE(
            NULLIF($1, ''),
            NULLIF(BTRIM(NULLIF(
                REGEXP_REPLACE($2, '\s+-\s+s[0-9]+e[0-9]+(\s+-\s+.*)?$', '', 'i'), $2
            )), ''),
            NULLIF(SPLIT_PART($2, ' - ', 1), ''),
            $2
        )"#,
        [Column::SeriesName.into_expr(), Column::ItemName.into_expr()],
    );
    query_top_media_ranking(pool, filter, limit, "Episode", Column::SeriesId, label).await
}

pub async fn query_user_activity_summary(
    pool: &PgPool,
    filter: &PlaybackStatsFilter,
) -> DbResult<Vec<UserActivitySummaryRow>> {
    query_user_activity_summary_with_limit(pool, filter, None).await
}

/// Full Emby reports use recency order. The dashboard ranks by duration,
/// preserving recency as the tie breaker before applying the SQL limit.
pub async fn query_user_activity_summary_with_limit(
    pool: &PgPool,
    filter: &PlaybackStatsFilter,
    limit: Option<i64>,
) -> DbResult<Vec<UserActivitySummaryRow>> {
    let filtered = filtered_activity(filter)
        .columns([
            Column::Id,
            Column::StartedAt,
            Column::UserId,
            Column::UserIdRaw,
            Column::UserNameSnapshot,
            Column::ItemName,
            Column::DeviceName,
            Column::ItemId,
        ])
        .column_as(net_seconds(), "net_secs");
    let order = if limit.is_some() {
        "a.total_time_secs DESC, a.latest_date DESC, a.user_id_raw"
    } else {
        "a.latest_date DESC, a.user_id_raw"
    };
    let ranking = format!(
        r#"agg AS (
               SELECT user_id_raw, MAX(started_at) AS latest_date,
                      COUNT(*) AS total_count, SUM(net_secs) AS total_time_secs
               FROM filtered
               GROUP BY user_id_raw
           ),
           latest AS (
               SELECT DISTINCT ON (user_id_raw)
                      user_id_raw, user_id, user_name_snapshot, item_name, device_name, item_id
               FROM filtered
               ORDER BY user_id_raw, started_at DESC, id DESC
           )
           SELECT a.user_id_raw,
                  COALESCE(NULLIF(u.name, ''), NULLIF(l.user_name_snapshot, ''), 'Not Known') AS user_name,
                  a.latest_date, a.total_count, a.total_time_secs,
                  l.item_name AS latest_item_name,
                  l.device_name AS latest_device_name,
                  l.item_id AS latest_item_id
           FROM agg a
           JOIN latest l ON l.user_id_raw = a.user_id_raw
           LEFT JOIN users u ON u.id = l.user_id
           ORDER BY {order}"#
    );
    let stmt = ranking_statement(filtered, &ranking, limit.map(|n| Ord::max(n, 0)));
    let rows = fetch_all::<super::UserActivitySummaryQueryRow>(&orm_db(pool), stmt).await?;
    Ok(rows.into_iter().map(Into::into).collect())
}

fn ilike(expr: Expr, pattern: &str) -> Expr {
    // PostgreSQL uses backslash by default. SeaQuery 1.0.2 otherwise
    // parenthesizes the ESCAPE clause inside the ILIKE operand.
    expr.ilike(pattern)
}

pub async fn query_user_playlist(
    pool: &PgPool,
    filter: &PlaybackStatsFilter,
    filter_name: Option<&str>,
    aggregate: bool,
) -> DbResult<Vec<UserPlaylistRow>> {
    let time = local_time(filter.tz_offset_mins, "HH24:MI:SS");
    let mut query = filtered_activity(filter)
        .column_as(local_time(filter.tz_offset_mins, "YYYY-MM-DD"), "play_date")
        .columns([
            Column::UserIdRaw,
            Column::ItemName,
            Column::ItemId,
            Column::ItemType,
        ]);
    if let Some(pattern) = filter_name.and_then(build_playlist_name_like_pattern) {
        query = query.filter(ilike(Column::ItemName.into_expr(), &pattern));
    }
    let query = if aggregate {
        query
            .column_as(time.min(), "play_time")
            .column_as(total_seconds(), "duration_secs")
            .column_as(Column::RemoteAddress.max().if_null(""), "remote_address")
            .group_by(Expr::col(Alias::new("play_date")))
            .group_by(Column::UserIdRaw)
            .group_by(Column::ItemName)
            .group_by(Column::ItemId)
            .group_by(Column::ItemType)
            .order_by_desc(Expr::col(Alias::new("play_date")))
            .order_by_desc(Expr::col(Alias::new("play_time")))
    } else {
        query
            .column_as(time, "play_time")
            .column_as(net_seconds().cast_as("bigint"), "duration_secs")
            .column(Column::RemoteAddress)
            .order_by_desc(Column::StartedAt)
            .order_by_desc(Column::Id)
    };
    query
        .into_model::<super::UserPlaylistQueryRow>()
        .all(&orm_db(pool))
        .await
        .map(|rows| rows.into_iter().map(Into::into).collect())
        .map_err(orm_err)
}

fn activity_rows(condition: Condition) -> Select<PlaybackActivity> {
    let user_name = Expr::cust_with_exprs(
        "COALESCE(NULLIF($1, ''), NULLIF($2, ''), 'Not Known')",
        [
            UserCol::Name.into_expr(),
            Column::UserNameSnapshot.into_expr(),
        ],
    );
    PlaybackActivity::find()
        .select_only()
        .columns([
            Column::Id,
            Column::StartedAt,
            Column::UpdatedAt,
            Column::UserId,
            Column::UserIdRaw,
            Column::ItemId,
            Column::EntityId,
            Column::SeriesId,
            Column::SeriesName,
            Column::ItemType,
            Column::ItemName,
            Column::PlaybackMethod,
            Column::TranscodeReasons,
            Column::ClientName,
            Column::DeviceId,
            Column::DeviceName,
            Column::RemoteAddress,
            Column::PlayDurationSecs,
            Column::PauseDurationSecs,
        ])
        .column_as(user_name, "user_name")
        .column_as(net_seconds(), "net_duration_secs")
        .join(JoinType::LeftJoin, Relation::Users.def())
        .filter(condition)
}

pub async fn query_user_day_items(
    pool: &PgPool,
    filter: &PlaybackStatsFilter,
) -> DbResult<Vec<PlaybackActivityRow>> {
    activity_rows(stats_filter_condition(filter))
        .order_by_asc(Column::StartedAt)
        .order_by_asc(Column::Id)
        .into_model::<super::PlaybackActivityQueryRow>()
        .all(&orm_db(pool))
        .await
        .map(|rows| rows.into_iter().map(Into::into).collect())
        .map_err(orm_err)
}

pub async fn query_type_filter_list(pool: &PgPool) -> DbResult<Vec<String>> {
    let query = PlaybackActivity::find()
        .select_only()
        .column(Column::ItemType)
        .distinct()
        .filter(Column::ItemType.ne(""))
        .order_by_asc(Column::ItemType);
    fetch_values(&orm_db(pool), query.as_query()).await
}

fn history_filter_condition(filter: &PlaybackHistoryFilter) -> Condition {
    let mut condition = stats_filter_condition(&filter.stats);
    if let Some(search) = filter
        .search
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let pattern = escape_like_substring(search);
        condition = condition.add(
            Condition::any()
                .add(ilike(Column::ItemName.into_expr(), &pattern))
                .add(ilike(Column::SeriesName.into_expr().if_null(""), &pattern))
                .add(ilike(
                    UserCol::Name
                        .into_expr()
                        .if_null(Column::UserNameSnapshot.into_expr()),
                    &pattern,
                )),
        );
    }
    for (column, value) in [
        (Column::ClientName, filter.client_name.as_deref()),
        (Column::DeviceName, filter.device_name.as_deref()),
        (Column::RemoteAddress, filter.remote_address.as_deref()),
    ] {
        if let Some(term) = value.map(str::trim).filter(|s| !s.is_empty()) {
            condition = condition.add(ilike(column.into_expr(), &escape_like_substring(term)));
        }
    }
    condition
}

pub async fn query_history_page(
    pool: &PgPool,
    filter: &PlaybackHistoryFilter,
) -> DbResult<(Vec<PlaybackActivityRow>, i64)> {
    let db = orm_db(pool);
    let query = activity_rows(history_filter_condition(filter));
    let limit = filter.limit.clamp(1, 200);
    let start = Ord::max(filter.start_index, 0);
    let page = query
        .clone()
        .order_by_desc(Column::StartedAt)
        .order_by_desc(Column::Id)
        .limit(limit as u64)
        .offset(start as u64);
    let rows = fetch_rows::<super::PlaybackActivityQueryRow>(&db, page.as_query()).await?;
    let total = match derived_total_from_page(start, Some(limit), rows.len()) {
        Some(total) => total,
        None => {
            let count = query.select_only().column_as(count_rows(), "total");
            fetch_optional_value(&db, count.as_query())
                .await?
                .unwrap_or_default()
        }
    };
    Ok((rows.into_iter().map(Into::into).collect(), total))
}

#[derive(FromQueryResult)]
struct AssetSummaryRow {
    resolution: Option<String>,
    codec: Option<String>,
    bucket_count: i64,
    movie_count: i64,
    series_count: i64,
    episode_count: i64,
    total_runtime_ticks: i64,
}

fn playable_media(column: Expr) -> Expr {
    Expr::cust_with_expr("$1 IN ('Movie', 'Episode', 'Video')", column)
}

fn resolution_label() -> Expr {
    let at_least = |width, height| VerCol::Width.gte(width).or(VerCol::Height.gte(height));
    Expr::case(at_least(3800, 2000), "4K")
        .case(at_least(1800, 1000), "1080p")
        .case(at_least(1200, 680), "720p")
        .case(at_least(1, 1), "SD")
        .finally("未知")
        .into()
}

fn video_codec_label() -> Expr {
    Expr::cust_with_expr(
        r#"CASE LOWER(COALESCE(TRIM($1), ''))
               WHEN 'hevc' THEN 'HEVC / H.265'
               WHEN 'h265' THEN 'HEVC / H.265'
               WHEN 'h264' THEN 'H.264 / AVC'
               WHEN 'avc' THEN 'H.264 / AVC'
               WHEN 'av1' THEN 'AV1'
               WHEN 'vp9' THEN 'VP9'
               WHEN 'mpeg4' THEN 'MPEG-4'
               WHEN 'mpeg2video' THEN 'MPEG-2'
               WHEN '' THEN '未知'
               ELSE UPPER(TRIM($1))
           END"#,
        VerCol::VideoCodec.into_expr(),
    )
}

fn primary_asset_query() -> Select<MediaEntities> {
    let playable = playable_media(EntCol::Type.into_expr());
    MediaEntities::find()
        .select_only()
        .column_as(EntCol::Type, "item_type")
        .column(VerCol::RunTimeTicks)
        .column_as(playable, "playable")
        .column_as(resolution_label(), "resolution")
        .column_as(video_codec_label(), "codec")
        .filter(EntCol::PrimaryVersionId.is_not_null())
        .filter(EntCol::Type.is_in(["Movie", "Series", "Episode"]))
        .join(JoinType::InnerJoin, EntRel::MediaVersions.def())
}

/// Count canonical entities once. Runtime and buckets use primary versions,
/// while storage covers all non-synthetic local versions.
pub async fn query_library_asset_stats(pool: &PgPool) -> DbResult<LibraryAssetStats> {
    let db = orm_db(pool);
    let (primary, values) = primary_asset_query()
        .into_query()
        .build(PostgresQueryBuilder);

    // Labels are non-null even for unknown formats. Only the grand total has
    // both labels NULL. Keep it even for an empty library or one with only folders.
    // arch-guard: allow-raw-sql(PostgreSQL GROUPING SETS computes primary totals and both histograms in one scan)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        format!(
            r#"SELECT resolution, codec,
                      COUNT(*) FILTER (WHERE playable) AS bucket_count,
                      COUNT(*) FILTER (WHERE item_type = 'Movie') AS movie_count,
                      COUNT(*) FILTER (WHERE item_type = 'Series') AS series_count,
                      COUNT(*) FILTER (WHERE item_type = 'Episode') AS episode_count,
                      COALESCE(SUM(run_time_ticks) FILTER (WHERE playable), 0)::bigint AS total_runtime_ticks
                 FROM ({primary}) AS assets
                GROUP BY GROUPING SETS ((), (resolution), (codec))
               HAVING GROUPING(resolution, codec) = 3 OR COUNT(*) FILTER (WHERE playable) > 0
                ORDER BY bucket_count DESC, resolution ASC, codec ASC"#
        ),
        values,
    );
    let mut stats = LibraryAssetStats::default();
    for row in fetch_all::<AssetSummaryRow>(&db, stmt).await? {
        let count = row.bucket_count;
        if let Some(label) = row.resolution {
            stats.by_resolution.push(AssetBucketRow { label, count });
        } else if let Some(label) = row.codec {
            stats.by_video_codec.push(AssetBucketRow { label, count });
        } else {
            stats.movie_count = row.movie_count;
            stats.series_count = row.series_count;
            stats.episode_count = row.episode_count;
            stats.total_runtime_ticks = row.total_runtime_ticks;
        }
    }

    let storage = MediaVersions::find()
        .select_only()
        .column_as(
            VerCol::Size.sum().if_null(0_i64).cast_as("bigint"),
            "local_storage_bytes",
        )
        .filter(VerCol::IsSynthetic.into_expr().not())
        .filter(VerCol::StrmTarget.is_null())
        .join(
            JoinType::InnerJoin,
            crate::entities::media_versions::Relation::MediaEntities.def(),
        )
        .filter(playable_media(EntCol::Type.into_expr()));
    stats.local_storage_bytes = fetch_optional_value(&db, storage.as_query())
        .await?
        .unwrap_or_default();
    Ok(stats)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn primary_asset_query_filters_primary_versions_and_core_types_with_inner_join() {
        let sql = primary_asset_query()
            .into_query()
            .to_string(PostgresQueryBuilder);
        assert!(
            str::contains(sql.as_str(), r#"INNER JOIN "media_versions""#),
            "{sql}"
        );
        assert!(!str::contains(sql.as_str(), "LEFT JOIN"), "{sql}");
        assert!(
            str::contains(
                sql.as_str(),
                r#""media_entities"."primary_version_id" IS NOT NULL"#
            ),
            "{sql}"
        );
        assert!(
            str::contains(
                sql.as_str(),
                r#""media_entities"."type" IN ('Movie', 'Series', 'Episode')"#
            ),
            "{sql}"
        );
    }
}
