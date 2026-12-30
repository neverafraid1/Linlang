//! PostgreSQL 19 regressions for playback reporting.

use anyhow::{Context, Result};
use chrono::{DateTime, Duration, Utc};
use emby_db::repo::{playback_reporting::*, users};
use serde_json::json;
use sqlx::{Connection, PgPool};
use uuid::Uuid;

use crate::common::{insert_test_library, insert_test_series_and_episodes, test_database_url};

async fn create_isolated_test_pool() -> Result<(PgPool, PgPool, String)> {
    let url = test_database_url();
    let admin = emby_db::pool::create_pool(&url, 1).await?;
    let name = format!("linlang_reporting_{}_test", Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&admin)
        .await?;
    let options = admin.connect_options().as_ref().clone().database(&name);
    let pool = sqlx::postgres::PgPoolOptions::new()
        // Inspect prepared page and aggregate statements on the same session.
        .max_connections(1)
        .connect_lazy_with(options);
    Ok((pool, admin, name))
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn playback_reporting_fk_23503_fallback_streaming_heatmap_and_analytics() -> Result<()> {
    // The retention and unknown-user deletes must never see other tests' rows.
    let (pool, admin, name) = create_isolated_test_pool().await?;
    // Join even on assertion failure so cleanup also runs when a regression occurs.
    let result = tokio::spawn(check_reporting(pool.clone())).await;
    pool.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE {name} WITH (FORCE)"
    )))
    .execute(&admin)
    .await?;
    result?
}

async fn insert_missing_user_activity(
    pool: &PgPool,
    missing: Uuid,
    start: DateTime<Utc>,
) -> Result<i64> {
    let activity = NewPlaybackActivity {
        started_at: start,
        updated_at: start,
        user_id: Some(missing),
        user_id_raw: uuid_to_raw(missing),
        user_name_snapshot: "Former viewer".into(),
        item_id: Some(101),
        entity_id: Some(201),
        series_id: None,
        series_name: None,
        item_type: "Movie".into(),
        item_name: "100%_Real".into(),
        playback_method: "DirectPlay".into(),
        transcode_reasons: String::new(),
        client_name: "Web".into(),
        device_id: "device".into(),
        device_name: "TV".into(),
        remote_address: "127.0.0.1".into(),
        play_duration_secs: 30,
        pause_duration_secs: 90,
    };
    let id = insert_activity(pool, &activity).await?;
    let stored: (Option<Uuid>, String, i32) = sqlx::query_as(
        "SELECT user_id, user_id_raw, pause_duration_secs FROM playback_activity WHERE id = $1",
    )
    .bind(id)
    .fetch_one(pool)
    .await?;
    assert_eq!(stored, (None, uuid_to_raw(missing), 30));

    let update = ActivityDurationUpdate {
        id,
        play_duration_secs: 3900,
        pause_duration_secs: 300,
        playback_method: Some("Transcode (Video)".into()),
        updated_at: start + Duration::seconds(3900),
    };
    update_activity_batch(
        pool,
        &[
            ActivityDurationUpdate {
                play_duration_secs: 2,
                ..update.clone()
            },
            update.clone(),
        ],
    )
    .await?;
    let row = || {
        sqlx::query_as::<_, (String, i32, String)>(
        "SELECT xmin::text, play_duration_secs, playback_method FROM playback_activity WHERE id = $1",
    ).bind(id).fetch_one(pool)
    };
    let saved = row().await?;
    assert_eq!(saved.1, 3900);
    update_activity_batch(pool, std::slice::from_ref(&update)).await?;
    assert_eq!(
        row().await?,
        saved,
        "a duplicate settlement must not rewrite the snapshot"
    );
    update_activity_batch(
        pool,
        &[ActivityDurationUpdate {
            updated_at: start + Duration::seconds(100),
            play_duration_secs: 100,
            playback_method: Some("DirectPlay".into()),
            ..update.clone()
        }],
    )
    .await?;
    assert_eq!(
        row().await?,
        saved,
        "late snapshot must not rewind the completed session"
    );
    update_activity_batch(
        pool,
        &[ActivityDurationUpdate {
            playback_method: Some("DirectStream".into()),
            ..update.clone()
        }],
    )
    .await?;
    assert_eq!(
        row().await?.2,
        "DirectStream",
        "method changes at the same instant still apply"
    );
    update_activity_batch(pool, &[update]).await?;
    // A different foreign key error must propagate, even if retrying with NULL
    // would succeed. This isolated database is dedicated to this case.
    let user = users::insert(pool, "Constrained", "", &json!({}), &json!({})).await?;
    sqlx::query("CREATE TABLE allowed_viewers (id uuid PRIMARY KEY)")
        .execute(pool)
        .await?;
    sqlx::query(
        "ALTER TABLE playback_activity ADD CONSTRAINT explicit_allowlist
                 FOREIGN KEY (user_id) REFERENCES allowed_viewers(id)",
    )
    .execute(pool)
    .await?;
    let disallowed = NewPlaybackActivity {
        user_id: Some(user),
        user_id_raw: uuid_to_raw(user),
        ..activity
    };
    let err = insert_activity(pool, &disallowed).await.unwrap_err();
    assert_eq!(err.sqlstate_code().as_deref(), Some("23503"));
    sqlx::query("ALTER TABLE playback_activity DROP CONSTRAINT explicit_allowlist")
        .execute(pool)
        .await?;
    Ok(id)
}

async fn import_episode(pool: &PgPool, start: DateTime<Utc>) -> Result<(Uuid, i64)> {
    let library = insert_test_library(pool, "Shows", "tvshows").await;
    let (series_id, episodes) = insert_test_series_and_episodes(
        pool,
        library,
        "100XXReal",
        42,
        6_000_000_000,
        &[(1, 1, "Pilot")],
    )
    .await;
    let user = users::insert(pool, "Viewer", "", &json!({}), &json!({})).await?;
    let ctx = get_playback_context(pool, episodes[0], user, "")
        .await?
        .context("missing episode context")?;
    assert_eq!(ctx.series_id, Some(series_id));
    assert_eq!(ctx.series_name.as_deref(), Some("100XXReal"));
    assert_eq!(ctx.user_name.as_deref(), Some("Viewer"));
    assert_eq!(ctx.session_client_name, None);
    let later = start + Duration::hours(1);
    let mut imported = ImportedPlaybackActivity {
        source_import_key: "source:episode".into(),
        started_at: later,
        updated_at: start,
        user_id: user,
        user_id_raw: uuid_to_raw(user),
        user_name_snapshot: "Old name".into(),
        item_id: None,
        entity_id: None,
        series_id: None,
        series_name: None,
        item_type: "Episode".into(),
        item_name: "100XXReal - s01e01 - Pilot".into(),
        playback_method: "DirectStream".into(),
        remote_address: String::new(),
        play_duration_secs: 10,
    };
    let other = users::insert(pool, "Other", "", &json!({}), &json!({})).await?;
    let conflict = ImportedPlaybackActivity {
        user_id: other,
        user_id_raw: uuid_to_raw(other),
        play_duration_secs: 999,
        item_id: Some(-1),
        ..imported.clone()
    };
    let first =
        insert_imported_activities_batch(pool, &[imported.clone(), conflict.clone()]).await?;
    assert_eq!(
        (first.inserted, first.updated, first.conflict_skipped),
        (1, 0, 1)
    );
    let stored: (Uuid, i32, Option<i64>) = sqlx::query_as(
        "SELECT user_id, play_duration_secs, item_id FROM playback_activity
         WHERE source_import_key = 'source:episode'",
    )
    .fetch_one(pool)
    .await?;
    assert_eq!(
        stored,
        (user, 10, None),
        "must not mix two owners in one import batch"
    );
    let short = imported.clone();
    imported.item_id = Some(episodes[0]);
    imported.play_duration_secs = 600;
    let second = insert_imported_activities_batch(pool, &[imported.clone(), short.clone()]).await?;
    assert_eq!(
        (second.inserted, second.updated, second.conflict_skipped),
        (0, 1, 0)
    );
    let version = || {
        sqlx::query_scalar::<_, String>(
            "SELECT xmin::text FROM playback_activity WHERE source_import_key = 'source:episode'",
        )
        .fetch_one(pool)
    };
    let before = version().await?;
    for snapshot in [imported, short] {
        let repeated = insert_imported_activities_batch(pool, &[snapshot]).await?;
        assert_eq!(
            (
                repeated.inserted,
                repeated.updated,
                repeated.unchanged,
                repeated.conflict_skipped
            ),
            (0, 0, 1, 0)
        );
        assert_eq!(
            version().await?,
            before,
            "same or shorter history is already represented"
        );
    }
    assert_eq!(
        insert_imported_activities_batch(pool, &[conflict])
            .await?
            .conflict_skipped,
        1
    );
    Ok((user, episodes[0]))
}

async fn check_report_projection(pool: &PgPool, user: Uuid, episode: i64) -> Result<()> {
    pool.acquire().await?.clear_cached_statements().await?;
    let report = users::names_with_primary_tags(pool, &[user, user, Uuid::new_v4()]).await?;
    assert_eq!(report, [(user, "Viewer".into(), None)]);
    let items = emby_db::repo::items::now_playing_titles(pool, &[episode, episode, -1]).await?;
    assert_eq!(
        items,
        [(
            episode,
            "Pilot".into(),
            "Episode".into(),
            Some(6_000_000_000)
        )]
    );
    let sql: Vec<String> = sqlx::query_scalar(
        "SELECT statement FROM pg_prepared_statements WHERE statement NOT LIKE '%pg_prepared_statements%'
         AND (statement LIKE '%user_images%' OR statement LIKE '%media_versions%')",
    ).fetch_all(pool).await?;
    assert_eq!(sql.len(), 2, "{sql:?}");
    for query in sql {
        for unrelated in [
            "password_hash",
            "configuration",
            "policy",
            "media_streams",
            "person_credits",
            "overview",
            "media_sources",
        ] {
            assert!(!query.contains(unrelated), "{query}");
        }
    }
    Ok(())
}

async fn check_reporting(pool: PgPool) -> Result<()> {
    emby_db::pool::run_migrations(&pool).await?;
    let pool = &pool;
    let empty = query_library_asset_stats(pool).await?;
    assert_eq!(empty.total_runtime_ticks, 0);
    assert!(empty.by_resolution.is_empty() && empty.by_video_codec.is_empty());
    let start: DateTime<Utc> = "2026-12-19T15:30:00Z".parse()?;
    let later = start + Duration::hours(1);
    let missing = Uuid::new_v4();
    // Exercise sub-microsecond input in the binary insert and both JSONB batches.
    let source = start + Duration::nanoseconds(700);
    let id = insert_missing_user_activity(pool, missing, source).await?;
    let (user, episode) = import_episode(pool, source).await?;
    check_report_projection(pool, user, episode).await?;

    let filter = PlaybackStatsFilter {
        start_utc: Some(start),
        end_utc: Some(later + Duration::seconds(1)),
        tz_offset_mins: 480,
        item_types: vec!["Movie".into(), "Episode".into()],
        min_duration_secs: 600,
        exclude_ignored_users: true,
        ..Default::default()
    };
    let scoped = PlaybackStatsFilter {
        user_id_raw: Some(uuid_to_raw(missing)),
        ..filter.clone()
    };
    let heatmap = accumulate_hourly_heatmap(pool, &scoped).await?;
    assert_eq!(heatmap.len(), 168);
    assert_eq!((heatmap["6-23"], heatmap["0-00"]), (1800, 1800));
    assert_eq!(heatmap.values().sum::<i64>(), 3600);

    let totals = query_overview_totals(pool, &filter).await?;
    assert_eq!(
        (
            totals.total_plays,
            totals.total_duration_secs,
            totals.active_users
        ),
        (2, 4200, 2)
    );
    assert_eq!((totals.transcode_count, totals.direct_stream_count), (1, 1));
    let days = query_daily_totals(pool, &filter).await?;
    assert_eq!(days.len(), 2);
    assert_eq!(
        (days[0].day.as_str(), days[0].total_duration_secs),
        ("2026-12-19", 3600)
    );
    assert_eq!(
        (days[1].day.as_str(), days[1].total_duration_secs),
        ("2026-12-20", 600)
    );
    assert_eq!(
        query_daily_user_usage(pool, &scoped, false).await?[0].value,
        3600
    );
    let breakdown =
        query_breakdown_with_limit(pool, &filter, BreakdownDimension::ClientName, Some(1)).await?;
    assert_eq!(breakdown.len(), 1);
    assert_eq!(
        (breakdown[0].label.as_str(), breakdown[0].time_secs),
        ("Web", 3600)
    );
    // Every group applies its own limit and matches the individual Emby
    // report, including normalized labels on imported rows with no client.
    for limit in [1, 10] {
        let groups = query_summary_breakdowns(pool, &filter, limit).await?;
        for (dimension, rows) in [
            (BreakdownDimension::ClientName, groups.by_client),
            (BreakdownDimension::DeviceName, groups.by_device),
            (BreakdownDimension::PlaybackMethod, groups.by_method),
            (BreakdownDimension::ItemType, groups.by_item_type),
        ] {
            assert_eq!(
                rows,
                query_breakdown_with_limit(pool, &filter, dimension, Some(limit)).await?
            );
        }
    }
    assert_eq!(
        query_top_movies(pool, &filter, None).await?[0].item_id,
        Some(101)
    );
    let shows = query_top_tv_shows(pool, &filter, Some(1)).await?;
    assert_eq!(
        (shows[0].label.as_str(), shows[0].item_id),
        ("100XXReal", Some(episode))
    );
    let summary = query_user_activity_summary_with_limit(pool, &filter, Some(1)).await?;
    assert_eq!(summary.len(), 1);
    assert_eq!(summary[0].user_name, "Former viewer");
    assert_eq!(
        query_user_activity_summary(pool, &filter).await?[0].user_name,
        "Viewer"
    );

    for (aggregate, literal) in [(false, "100%"), (true, "_real"), (true, "100%_real")] {
        let playlist = query_user_playlist(pool, &filter, Some(literal), aggregate).await?;
        assert_eq!(playlist.len(), 1);
        assert_eq!(
            (playlist[0].play_time.as_str(), playlist[0].duration_secs),
            ("23:30:00", 3600)
        );
    }
    pool.acquire().await?.clear_cached_statements().await?;
    let mut history_filter = PlaybackHistoryFilter {
        stats: filter.clone(),
        search: Some("viewer".into()),
        start_index: 1,
        limit: 10,
        ..Default::default()
    };
    let (history, count) = query_history_page(pool, &history_filter).await?;
    assert_eq!((count, history.len(), history[0].id), (2, 1, id));
    let statements: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pg_prepared_statements WHERE statement LIKE '%playback_activity%'
         AND statement NOT LIKE '%pg_prepared_statements%'",
    )
    .fetch_one(pool)
    .await?;
    assert_eq!(
        statements, 1,
        "short page should not issue a separate count"
    );
    for (start, limit, length) in [(0, 1, 1), (1, 1, 1), (3, 10, 0), (-1, 500, 2)] {
        history_filter.start_index = start;
        history_filter.limit = limit;
        let (history, count) = query_history_page(pool, &history_filter).await?;
        assert_eq!((count, history.len()), (2, length));
    }
    assert_eq!(query_type_filter_list(pool).await?, ["Episode", "Movie"]);
    let activities = query_user_day_items(pool, &filter).await?;
    assert_eq!(
        activities
            .iter()
            .map(|row| (row.started_at, row.updated_at))
            .collect::<Vec<_>>(),
        [(start, start + Duration::seconds(3900)), (later, later)]
    );
    // Only storage should include the second local version of the episode.
    sqlx::query(
        "WITH extra AS (
            INSERT INTO media_presentations (entity_id, library_id)
            SELECT entity_id, library_id FROM media_versions WHERE id = $1
            RETURNING id, entity_id, library_id
         )
         INSERT INTO media_versions (presentation_id, entity_id, library_id, path,
                                     run_time_ticks, width, video_codec, size)
         SELECT id, entity_id, library_id, '/media/alternate.mkv', 9000000000, 3840, 'hevc', 700000000
         FROM extra",
    )
    .bind(episode)
    .execute(pool)
    .await?;
    pool.acquire().await?.clear_cached_statements().await?;
    let assets = query_library_asset_stats(pool).await?;
    assert_eq!(
        (
            assets.series_count,
            assets.episode_count,
            assets.total_runtime_ticks
        ),
        (1, 1, 6_000_000_000)
    );
    assert_eq!(assets.local_storage_bytes, 1_200_000_000);
    assert_eq!(
        (assets.by_resolution.len(), assets.by_video_codec.len()),
        (1, 1)
    );
    assert_eq!(
        (
            assets.by_resolution[0].count,
            assets.by_video_codec[0].count
        ),
        (1, 1)
    );
    assert_eq!(assets.by_resolution[0].label, "1080p");
    assert_eq!(assets.by_video_codec[0].label, "H.264 / AVC");
    let statements: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pg_prepared_statements WHERE statement LIKE '%media_versions%'
         AND statement NOT LIKE '%pg_prepared_statements%'",
    )
    .fetch_one(pool)
    .await?;
    assert_eq!(statements, 2, "one primary summary and one storage query");

    add_ignored_user(pool, &missing.to_string()).await?;
    add_ignored_user(pool, &uuid_to_raw(missing)).await?;
    assert_eq!(list_ignored_users(pool).await?, [uuid_to_raw(missing)]);
    assert_eq!(
        query_overview_totals(pool, &filter)
            .await?
            .total_duration_secs,
        600
    );
    assert!(query_top_movies(pool, &filter, None).await?.is_empty());
    remove_ignored_user(pool, &missing.to_string()).await?;
    assert_eq!(delete_older_than_batched(pool, start, 100, None).await?, 0);
    assert_eq!(delete_unknown_users(pool).await?, 1);
    assert_eq!(
        query_user_day_items(pool, &filter).await?[0].user_id,
        Some(user)
    );
    assert_eq!(
        delete_older_than_batched(pool, later + Duration::seconds(1), 100, None).await?,
        1
    );
    assert_eq!(query_overview_totals(pool, &filter).await?.total_plays, 0);

    // Exercise multiple cursor fetches and multiple retention batches.
    sqlx::query(
        "INSERT INTO playback_activity
            (started_at, user_id_raw, item_type, item_name, play_duration_secs)
         SELECT $1, $2, 'Movie', 'Short', 600 FROM generate_series(1, 16385)",
    )
    .bind(start)
    .bind(uuid_to_raw(missing))
    .execute(pool)
    .await?;
    let heatmap = accumulate_hourly_heatmap(pool, &scoped).await?;
    assert_eq!(heatmap["6-23"], 16_385 * 600);
    let (_, cancel) = tokio::sync::watch::channel(true);
    assert_eq!(
        delete_older_than_batched(pool, later, 100, Some(&cancel)).await?,
        0
    );
    assert_eq!(
        delete_older_than_batched(pool, later, 10_000, None).await?,
        16_385
    );
    check_unknown_viewer_cleanup(pool, user).await?;
    check_settlement_retries(pool, user, episode).await
}

async fn check_unknown_viewer_cleanup(pool: &PgPool, user: Uuid) -> Result<()> {
    // A live FK is authoritative even if a legacy identifier uses another
    // format. Raw-only imports with a matching user are also still known.
    sqlx::query(
        "INSERT INTO playback_activity (user_id, user_id_raw, item_type, item_name)
         VALUES ($1, 'legacy', 'Movie', 'Live FK'),
                (NULL, $2, 'Movie', 'Known raw ID'),
                (NULL, 'former', 'Movie', 'Unknown raw ID')",
    )
    .bind(user)
    .bind(uuid_to_raw(user))
    .execute(pool)
    .await?;
    assert_eq!(delete_unknown_users(pool).await?, 1);
    let kept: Vec<String> =
        sqlx::query_scalar("SELECT item_name FROM playback_activity ORDER BY id")
            .fetch_all(pool)
            .await?;
    assert_eq!(kept, ["Live FK", "Known raw ID"]);
    Ok(())
}

async fn check_settlement_retries(pool: &PgPool, user_id: Uuid, item: i64) -> Result<()> {
    use emby_app::playback_reporting::{
        PlaybackReportingEvent as Event, PlaybackReportingQueue, PlaybackReportingState,
        start_playback_reporting_worker,
    };
    use emby_core::playback_reporting::PlaybackReportingConfig;
    use std::sync::Arc;
    use tokio::sync::{oneshot, watch};

    // Sequences survive failed statements, so they count attempted writes too.
    // Fail the first delete transiently, then the next independent one permanently.
    for ddl in [
        "CREATE SEQUENCE test_updates",
        "CREATE SEQUENCE test_deletes",
        r#"CREATE FUNCTION count_settlements() RETURNS trigger LANGUAGE plpgsql AS $$
           DECLARE attempt bigint;
           BEGIN
             IF TG_OP = 'UPDATE' THEN
               PERFORM nextval('test_updates');
               RETURN NEW;
             END IF;
             attempt := nextval('test_deletes');
             IF attempt = 1 THEN
               RAISE EXCEPTION 'transient' USING ERRCODE = '40001';
             ELSIF attempt = 3 THEN
               RAISE EXCEPTION 'permanent' USING ERRCODE = '23514';
             END IF;
             RETURN OLD;
           END; $$"#,
        "CREATE TRIGGER check_writes BEFORE UPDATE OR DELETE ON playback_activity
            FOR EACH ROW EXECUTE FUNCTION count_settlements()",
    ] {
        sqlx::query(ddl).execute(pool).await?;
    }

    let start = Utc::now();
    let progress = |session: &str, secs| Event::Progress {
        session_id: session.into(),
        user_id,
        logical_item_id: Some(item),
        item_id: Some(item),
        play_session_id: Some(session.into()),
        play_method: None,
        is_paused: None,
        client_name: None,
        device_id: String::new(),
        device_name: None,
        remote_address: None,
        first_occurred_at: start,
        occurred_at: start + Duration::seconds(secs),
    };
    let disable = || {
        Event::SetPolicy(PlaybackReportingConfig {
            enabled: false,
            ..Default::default()
        })
    };
    let queue = PlaybackReportingQueue::default();
    let flush = || {
        let (tx, rx) = oneshot::channel();
        assert!(queue.enqueue(Event::Flush(tx)));
        rx
    };
    assert!(queue.enqueue(progress("keep", 20)));
    assert!(queue.enqueue(progress("transient", 5)));
    assert!(queue.enqueue(disable()));
    let recovered = flush();
    assert!(queue.enqueue(Event::SetPolicy(PlaybackReportingConfig::default())));
    assert!(queue.enqueue(progress("permanent", 5)));
    assert!(queue.enqueue(disable()));
    let failed = flush();
    let drained = flush();
    queue.close();
    let (_shutdown, rx) = watch::channel(false);
    start_playback_reporting_worker(
        pool.clone(),
        Arc::new(PlaybackReportingState::default()),
        queue,
        rx,
    )
    .await?;
    recovered.await??;
    let err = failed.await?.unwrap_err();
    assert_eq!(err.sqlstate_code().as_deref(), Some("23514"));
    drained.await??;
    let attempts: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT last_value FROM test_updates), (SELECT last_value FROM test_deletes)",
    )
    .fetch_one(pool)
    .await?;
    assert_eq!(
        attempts,
        (1, 3),
        "must retry only the failed transient delete"
    );
    Ok(())
}
