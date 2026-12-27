//! SeaORM Batch 2 Task 4 (`playstate`) PostgreSQL 18 integration regressions.

use crate::common::{empty_media_insert, insert_test_library, test_pool_with_size, unique_tmdb_id};
use chrono::{DateTime, Duration, Utc};
use emby_db::repo::{items, playstate, sessions, user_data_key::ResolvedMediaRef, users};
use serde_json::json;
use sqlx::{Connection, PgPool, Row};
use uuid::Uuid;

const EMBY_TIME: &str = "2026-12-23T01:02:03.1234567Z";
const STORED_TIME: &str = "2026-12-23T01:02:03.123456Z";

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn reimport_seven_digit_emby_timestamp_preserves_local_hide() {
    let pool = test_pool_with_size(1).await;
    let name = format!("reimport-{}", Uuid::new_v4());
    let user = users::insert(&pool, &name, "", &json!({}), &json!({}))
        .await
        .unwrap();
    let library = insert_test_library(&pool, &name, "movies").await;
    let mut item = empty_media_insert(name.clone(), "Movie", library);
    item.path = Some(format!("/media/{name}.mkv"));
    let movie = items::insert(&pool, &item).await.unwrap();
    let date: DateTime<Utc> = EMBY_TIME.parse().unwrap();

    // Seed both watch timestamps through the same binary binding as legacy imports.
    playstate::record_playback_progress(&pool, user, movie, 400, None, None, date)
        .await
        .unwrap();
    playstate::set_hide_from_resume(&pool, user, movie, true)
        .await
        .unwrap();
    let before = playstate::get(&pool, user, movie).await.unwrap().unwrap();
    assert!(before.hide_from_resume);
    assert_eq!(before.last_played_date, Some(STORED_TIME.parse().unwrap()));

    let imported = playstate::ImportedUserItemData {
        media_ref: ResolvedMediaRef::local(movie),
        played: false,
        play_count: 0,
        playback_position_ticks: 400,
        is_favorite: false,
        last_played_date: Some(date),
        rating: None,
        hide_from_resume: Some(false),
    };
    let stats = playstate::merge_imported_user_data_batch(&pool, user, &[imported])
        .await
        .unwrap();
    assert_eq!(stats.merged, 1);
    let after = playstate::get(&pool, user, movie).await.unwrap().unwrap();
    assert!(
        after.hide_from_resume,
        "same snapshot changed local visibility: {after:?}"
    );
    assert_eq!(after.last_played_date, before.last_played_date);
}

async fn check_heartbeat_guard(pool: &PgPool, user: Uuid, movie: i64, copy: i64) {
    let session = Uuid::new_v4().to_string();
    sessions::insert(
        pool,
        &session,
        Some(user),
        &session,
        None,
        None,
        None,
        None,
        None,
        &json!({}),
    )
    .await
    .unwrap();
    let now: DateTime<Utc> = EMBY_TIME.parse().unwrap();
    let heartbeat = |position, delay| {
        (
            session.clone(),
            user,
            movie,
            position,
            None,
            None,
            now + Duration::seconds(delay),
        )
    };
    sessions::update_now_playing(pool, &session, Some(movie), None)
        .await
        .unwrap();
    assert_eq!(
        playstate::record_playback_progress_batch(pool, &[heartbeat(200, 0), heartbeat(100, -1)])
            .await
            .unwrap(),
        [user]
    );
    // Even a switch to a copy with the same data key invalidates the old item ID.
    for current in [Some(copy), None] {
        sessions::update_now_playing(pool, &session, current, None)
            .await
            .unwrap();
        assert!(
            playstate::record_playback_progress_batch(pool, &[heartbeat(300, 1)])
                .await
                .unwrap()
                .is_empty()
        );
        let state = playstate::get(pool, user, movie).await.unwrap().unwrap();
        assert_eq!(state.playback_position_ticks, 200);
        assert_eq!(state.last_played_date, Some(STORED_TIME.parse().unwrap()));
    }
}

async fn check_import_after_reset(pool: &PgPool, user: Uuid, movie: i64, copy: i64) {
    playstate::mark_played(pool, user, movie, Utc::now())
        .await
        .unwrap();
    playstate::mark_unplayed(pool, user, movie).await.unwrap();
    let reset_at: chrono::DateTime<Utc> = sqlx::query_scalar(
        "SELECT playback_position_updated_at FROM user_item_data WHERE user_id = $1",
    )
    .bind(user)
    .fetch_one(pool)
    .await
    .unwrap();
    let imported = |id, date: Option<chrono::DateTime<Utc>>| playstate::ImportedUserItemData {
        media_ref: ResolvedMediaRef::local(id),
        played: true,
        play_count: 3,
        playback_position_ticks: 400,
        is_favorite: date.is_none(),
        last_played_date: date,
        rating: None,
        hide_from_resume: Some(true),
    };
    for date in [Some(reset_at - Duration::seconds(1)), Some(reset_at), None] {
        playstate::merge_imported_user_data_batch(pool, user, &[imported(copy, date)])
            .await
            .unwrap();
        let state = playstate::get(pool, user, movie).await.unwrap().unwrap();
        assert!(!state.played && !state.hide_from_resume);
        assert_eq!(state.playback_position_ticks, 0);
        assert_eq!(state.play_count, 0);
        assert_eq!(state.last_played_date, None);
        assert_eq!(state.is_favorite, date.is_none());
    }

    let newer = reset_at + Duration::seconds(1);
    let mut watched = imported(movie, Some(newer));
    watched.rating = Some(8.5);
    let stats =
        playstate::merge_imported_user_data_batch(pool, user, &[watched, imported(copy, None)])
            .await
            .unwrap();
    assert_eq!(stats.merged, 1);
    let state = playstate::get(pool, user, copy).await.unwrap().unwrap();
    assert!(state.played && state.is_favorite && state.hide_from_resume);
    assert_eq!(state.play_count, 3);
    assert_eq!(state.playback_position_ticks, 400);
    assert_eq!(state.last_played_date, Some(newer));
    assert_eq!(state.rating, Some(8.5));

    playstate::record_playback_progress(
        pool,
        user,
        copy,
        500,
        None,
        None,
        newer + Duration::seconds(1),
    )
    .await
    .unwrap();
}

async fn check_resume_queries(pool: &PgPool) {
    // Inspect the page, count and lite hydration SQL on the same PostgreSQL session.
    let statements: Vec<String> = sqlx::query_scalar(
        "SELECT statement FROM pg_prepared_statements
         WHERE statement ILIKE '%media_entities%' AND statement NOT LIKE '%pg_prepared_statements%'",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    let lookups: Vec<_> = statements
        .iter()
        .filter(|s| s.contains("user_item_data"))
        .collect();
    assert_eq!(lookups.len(), 2, "{statements:#?}");
    let mut tx = pool.begin().await.unwrap();
    sqlx::raw_sql("SET LOCAL enable_seqscan = off; SET LOCAL plan_cache_mode = force_generic_plan")
        .execute(&mut *tx)
        .await
        .unwrap();
    for lookup in lookups {
        let sql = lookup.replace('"', "");
        assert!(sql.contains("primary_version_id IS NOT NULL"), "{sql}");
        let plan = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "EXPLAIN (GENERIC_PLAN, COSTS OFF) {lookup}"
        )))
        .fetch_all(&mut *tx)
        .await
        .unwrap()
        .iter()
        .map(|row| row.get::<&str, _>(0))
        .collect::<Vec<_>>()
        .join("\n");
        assert!(plan.contains("idx_user_item_data_resume_page"), "{plan}");
    }
    tx.rollback().await.unwrap();

    let lite = statements
        .iter()
        .find(|s| s.contains("media_source_run_time_ticks"))
        .unwrap();
    assert!(!lite.contains('*'), "wildcard in lite projection: {lite}");
    let columns: std::collections::HashSet<_> = lite
        .split(|c: char| !c.is_alphanumeric() && c != '_')
        .collect();
    for column in [
        "media_sources",
        "media_streams",
        "people",
        "genres",
        "studios",
        "tags",
        "chapters",
        "external_urls",
        "remote_trailers",
        "locked_fields",
    ] {
        assert!(
            !columns.contains(column),
            "lite projection named {column}: {lite}"
        );
    }
    assert_eq!(statements.len(), 3, "{statements:#?}");
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn playstate_heartbeat_guard_unplayed_import_protection_and_resume_index() {
    let pool = test_pool_with_size(1).await;
    let name = format!("playstate-{}", Uuid::new_v4());
    let user = users::insert(&pool, &name, "", &json!({}), &json!({}))
        .await
        .unwrap();
    let first = insert_test_library(&pool, &name, "movies").await;
    let second = insert_test_library(&pool, &format!("{name}-copy"), "movies").await;
    let mut item = empty_media_insert(name.clone(), "Movie", first);
    item.provider_ids = json!({"Tmdb": unique_tmdb_id().to_string()});
    item.path = Some(format!("/media/{name}.mkv"));
    item.media_streams = json!([{"Type": "Video"}]);
    item.media_sources = json!([{"RunTimeTicks": 900}]);
    item.image_tags = json!({"Primary": "poster"});
    item.backdrop_image_tags = json!(["backdrop"]);
    item.extra_data = json!({"entity": true});
    item.official_rating = Some("R".into());
    let movie = items::insert(&pool, &item).await.unwrap();
    item.library_id = second;
    item.path = Some(format!("/media/{name}-copy.mkv"));
    item.official_rating = Some("PG".into());
    item.tags = json!(["Family"]);
    let copy = items::insert(&pool, &item).await.unwrap();
    sqlx::query("UPDATE media_versions SET extra_data = $2 WHERE id = $1")
        .bind(movie)
        .bind(json!({"version": true}))
        .execute(&pool)
        .await
        .unwrap();

    check_heartbeat_guard(&pool, user, movie, copy).await;
    check_import_after_reset(&pool, user, movie, copy).await;

    let libraries = [first, second];
    let types = [String::from("movie")];
    let page = async |lite, rating, tags: Option<&[String]>| {
        playstate::get_resume_item_page_projected(
            &pool,
            user,
            &libraries,
            None,
            Some(&types),
            rating,
            tags,
            true,
            0,
            10,
            lite,
        )
        .await
        .unwrap()
    };
    pool.acquire()
        .await
        .unwrap()
        .clear_cached_statements()
        .await
        .unwrap();
    let lite = page(true, None, None).await;
    assert_eq!(lite.len(), 1);
    let row = &lite[0];
    assert_eq!(row.id, movie);
    assert_eq!(row.media_streams, json!([]));
    assert_eq!(row.media_sources, json!([]));
    assert_eq!(row.media_source_run_time_ticks, Some(900));
    assert_eq!(row.provider_ids, item.provider_ids);
    assert_eq!(row.image_tags, item.image_tags);
    assert_eq!(row.backdrop_image_tags, item.backdrop_image_tags);
    assert_eq!(row.extra_data, json!({"entity": true, "version": true}));
    assert_eq!(
        playstate::count_resume_items(
            &pool,
            user,
            &libraries,
            None,
            Some(&types),
            None,
            None,
            true,
        )
        .await
        .unwrap(),
        1
    );
    check_resume_queries(&pool).await;

    let full = page(false, None, None).await;
    assert_eq!(full.len(), 1);
    assert_eq!(full[0].id, movie);
    assert_eq!(full[0].media_streams, item.media_streams);
    let family = [String::from(" FAMILY ")];
    for (rating, tags, expected) in [
        (None, Some(family.as_slice()), vec![copy]),
        (Some(5), Some(family.as_slice()), vec![copy]),
        (Some(1), None, vec![]),
    ] {
        let rows = page(true, rating, tags).await;
        assert_eq!(rows.iter().map(|row| row.id).collect::<Vec<_>>(), expected);
        let total = playstate::count_resume_items(
            &pool,
            user,
            &libraries,
            None,
            Some(&types),
            rating,
            tags,
            true,
        )
        .await
        .unwrap();
        assert_eq!(total, expected.len() as i64);
    }

    // Hydration must restore watch order even when the newer version has a higher ID.
    let mut next = empty_media_insert(format!("{name}-next"), "Movie", first);
    next.path = Some(format!("/media/{name}-next.mkv"));
    let next_id = items::insert(&pool, &next).await.unwrap();
    playstate::record_playback_progress(
        &pool,
        user,
        next_id,
        600,
        None,
        None,
        Utc::now() + Duration::days(1),
    )
    .await
    .unwrap();
    let rows = page(true, None, None).await;
    assert_eq!(
        rows.iter().map(|row| row.id).collect::<Vec<_>>(),
        [next_id, movie]
    );
    let second_page = playstate::get_resume_item_page(
        &pool,
        user,
        &libraries,
        Some(second),
        None,
        None,
        None,
        false,
        0,
        1,
    )
    .await
    .unwrap();
    assert_eq!(second_page.len(), 1);
    assert_eq!(second_page[0].id, copy);
}
