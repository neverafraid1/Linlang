//! SeaORM Batch 2 Task 4 (`playstate`) PostgreSQL 19 integration regressions.

use crate::common::{
    empty_media_insert, insert_test_library, test_pool_with_size, unique_tmdb_id,
    wait_for_blocked_query,
};
use chrono::{DateTime, Duration, Utc};
use emby_db::repo::{
    collections, items, libraries, playstate, sessions, user_data_key::ResolvedMediaRef, users,
};
use serde_json::json;
use sqlx::{Connection, PgPool, Row};
use uuid::Uuid;

const EMBY_TIME: &str = "2026-12-23T01:02:03.1234567Z";
const STORED_TIME: &str = "2026-12-23T01:02:03.123456Z";

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn mixed_playstate_batch_waits_for_user_delete_before_upsert() -> anyhow::Result<()> {
    // Two competing repository sessions plus a barrier observing their lock order.
    let pool = test_pool_with_size(3).await;
    let name = format!("batch-delete-{}", Uuid::new_v4());
    let user = users::insert(&pool, &name, "", &json!({}), &json!({})).await?;
    let collection = collections::insert(&pool, &name, Some(user), false).await?;
    let library = insert_test_library(&pool, &name, "movies").await;
    let mut versions = Vec::new();
    for suffix in ["a", "b"] {
        let mut item = empty_media_insert(format!("{name}-{suffix}"), "Movie", library);
        item.path = Some(format!("/media/{name}-{suffix}.mkv"));
        versions.push(items::insert(&pool, &item).await?);
    }
    // The first content ID in numeric order must update a row. Only the second
    // insert would otherwise trigger the FK check on the locked user.
    let keys: std::collections::HashMap<i64, i64> =
        items::get_by_ids_projected(&pool, &versions, items::MediaItemFields::BASIC)
            .await?
            .into_iter()
            .map(|row| (row.id, row.content_id))
            .collect();
    versions.sort_by(|a, b| keys[a].cmp(&keys[b]));
    assert_ne!(keys[&versions[0]], keys[&versions[1]]);
    playstate::mark_unplayed(&pool, user, versions[0]).await?;

    // Pause users::delete after FOR UPDATE on users and before its cascade.
    let mut gate = pool.begin().await?;
    let gate_pid =
        sqlx::query_scalar("SELECT pg_backend_pid() FROM collections WHERE id = $1 FOR UPDATE")
            .bind(collection)
            .fetch_one(&mut *gate)
            .await?;
    let (deleted, batch) = tokio::join!(users::delete(&pool, user), async {
        let (deleter, _) = wait_for_blocked_query(&mut gate, gate_pid).await?;
        let (written, observed) = tokio::join!(
            playstate::set_played_many(&pool, user, &versions, Some(Utc::now())),
            async {
                let (_, query) = wait_for_blocked_query(&mut gate, deleter).await?;
                let unlocked: Vec<i64> = sqlx::query_scalar(
                    "SELECT content_id FROM user_item_data WHERE user_id = $1 FOR UPDATE SKIP LOCKED",
                )
                .bind(user)
                .fetch_all(&mut *gate)
                .await?;
                gate.commit().await?;
                anyhow::Ok((query, unlocked))
            }
        );
        assert!(!written?, "Deleted user cannot receive a play event");
        observed
    });
    deleted?;
    let (query, unlocked) = batch?;
    assert!(
        query.contains("users") && query.contains("FOR KEY SHARE"),
        "{query}"
    );
    assert_eq!(unlocked, [keys[&versions[0]]]);
    assert!(users::get_by_id(&pool, user).await?.is_none());
    assert!(!playstate::set_played_many(&pool, user, &versions, None).await?);
    assert!(
        playstate::get_for_user_and_ids(&pool, user, &versions)
            .await?
            .is_empty()
    );
    libraries::delete(&pool, library).await?;
    Ok(())
}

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
    item.run_time_ticks = Some(1600);
    let movie = items::insert(&pool, &item).await.unwrap();
    assert!(
        playstate::get_with_runtime(&pool, user, movie)
            .await
            .unwrap()
            .is_none()
    );
    let date: DateTime<Utc> = EMBY_TIME.parse().unwrap();

    for (row, changed) in [
        playstate::set_favorite(&pool, user, movie, false)
            .await
            .unwrap(),
        playstate::set_hide_from_resume(&pool, user, movie, false)
            .await
            .unwrap(),
    ] {
        assert!(row.is_none());
        assert!(!changed);
    }
    assert!(playstate::get(&pool, user, movie).await.unwrap().is_none());

    // Seed both watch timestamps through the same binary binding as legacy imports.
    playstate::record_playback_progress(&pool, user, movie, 400, None, None, date)
        .await
        .unwrap();
    playstate::set_hide_from_resume(&pool, user, movie, true)
        .await
        .unwrap();
    let before = playstate::get(&pool, user, movie).await.unwrap().unwrap();
    assert!(before.hide_from_resume);
    let stamp = || {
        sqlx::query_scalar::<_, i64>(
            "SELECT xmin::text::bigint FROM user_item_data WHERE user_id=$1 AND content_id=$2",
        )
        .bind(user)
        .bind(before.content_id)
        .fetch_one(&pool)
    };
    let initial = stamp().await.unwrap();
    assert!(
        !playstate::update_from_user_data(&pool, user, movie, None, None, Some(before.play_count))
            .await
            .unwrap()
    );
    assert_eq!(stamp().await.unwrap(), initial);
    let (unchanged, changed) = playstate::set_hide_from_resume(&pool, user, movie, true)
        .await
        .unwrap();
    let unchanged = unchanged.unwrap();
    assert!(!changed && unchanged.hide_from_resume);
    assert_eq!(
        unchanged.playback_position_ticks,
        before.playback_position_ticks
    );
    assert_eq!(stamp().await.unwrap(), initial);
    for value in [true, false] {
        assert!(
            playstate::set_favorite(&pool, user, movie, value)
                .await
                .unwrap()
                .1
        );
        let updated = stamp().await.unwrap();
        let (same, changed) = playstate::set_favorite(&pool, user, movie, value)
            .await
            .unwrap();
        let same = same.unwrap();
        assert!(!changed && same.hide_from_resume);
        assert_eq!(same.is_favorite, value);
        assert_eq!(stamp().await.unwrap(), updated);
    }
    let (progress, runtime) = playstate::get_with_runtime(&pool, user, movie)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(progress.playback_position_ticks, 400);
    assert_eq!(runtime, Some(1600));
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
    let batch = [imported];
    let before_import = stamp().await.unwrap();
    let stats = playstate::merge_imported_user_data_batch(&pool, user, &batch)
        .await
        .unwrap();
    assert_eq!(stats.merged, 1);
    assert_eq!(stamp().await.unwrap(), before_import);
    let after = playstate::get(&pool, user, movie).await.unwrap().unwrap();
    assert!(
        after.hide_from_resume,
        "same snapshot changed local visibility: {after:?}"
    );
    assert_eq!(after.last_played_date, before.last_played_date);

    // An older snapshot may still add a favorite or fill a missing rating.
    let mut metadata = batch[0].clone();
    metadata.last_played_date = Some(date - Duration::seconds(1));
    metadata.playback_position_ticks = 100;
    metadata.is_favorite = true;
    playstate::merge_imported_user_data_batch(&pool, user, std::slice::from_ref(&metadata))
        .await
        .unwrap();
    assert!(
        playstate::get(&pool, user, movie)
            .await
            .unwrap()
            .unwrap()
            .is_favorite
    );
    metadata.rating = Some(7.5);
    playstate::merge_imported_user_data_batch(&pool, user, &[metadata])
        .await
        .unwrap();
    let enriched = playstate::get(&pool, user, movie).await.unwrap().unwrap();
    assert_eq!(enriched.rating, Some(7.5));
    assert!(enriched.hide_from_resume);
    assert_eq!(enriched.playback_position_ticks, 400);

    users::delete(&pool, user).await.unwrap();
    let skipped = playstate::merge_imported_user_data_batch(&pool, user, &batch)
        .await
        .unwrap();
    assert_eq!(
        (skipped.merged, skipped.deferred, skipped.skipped),
        (0, 0, 1)
    );
    libraries::delete(&pool, library).await.unwrap();
}

async fn check_heartbeat_guard(pool: &PgPool, user: Uuid, movie: i64, copy: i64) {
    let device = Uuid::new_v4().to_string();
    let session = {
        let tx = emby_db::begin_tx(pool).await.unwrap();
        let user_row = users::lock_for_login(&tx, user).await.unwrap().unwrap();
        let issued = sessions::login_tx(
            &tx,
            &user_row,
            sessions::SessionDevice {
                id: &device,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .unwrap();
        tx.commit().await.unwrap();
        issued.row.id
    };
    let now: DateTime<Utc> = EMBY_TIME.parse().unwrap();
    let heartbeat = |position, delay| {
        (
            session.clone(),
            user,
            (movie, copy),
            position,
            None,
            None,
            now + Duration::seconds(delay),
        )
    };
    playstate::commit_report(
        pool,
        playstate::ReportWrite {
            session_id: &session,
            item_id: movie,
            now_playing: playstate::NowPlaying::Start {
                position: None,
                capabilities: None,
            },
            previous: None,
            history: None,
            activity: None,
            tracks: None,
        },
    )
    .await
    .unwrap();
    let mut missing_user = heartbeat(900, 1);
    missing_user.1 = Uuid::new_v4();
    let mut missing_version = heartbeat(800, 2);
    missing_version.2 = (movie, i64::MAX);
    assert_eq!(
        playstate::record_playback_progress_batch(
            pool,
            &[
                heartbeat(200, 0),
                missing_user,
                heartbeat(100, -1),
                missing_version
            ]
        )
        .await
        .unwrap(),
        [user]
    );
    let preferred: i64 =
        sqlx::query_scalar("SELECT resume_version_id FROM user_item_data WHERE user_id = $1")
            .bind(user)
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(preferred, copy);
    // A batch retry and Stop replaying the same observation leave the
    // stored row, including the preferred version, untouched.
    let stamp = || {
        sqlx::query_scalar::<_, String>("SELECT xmin::text FROM user_item_data WHERE user_id = $1")
            .bind(user)
            .fetch_one(pool)
    };
    let flushed = stamp().await.unwrap();
    assert!(
        playstate::record_playback_progress_batch(pool, &[heartbeat(200, 0)])
            .await
            .unwrap()
            .is_empty()
    );
    playstate::record_playback_progress(pool, user, copy, 200, None, None, now)
        .await
        .unwrap();
    assert_eq!(stamp().await.unwrap(), flushed);
    // Different observations can share a PostgreSQL timestamp.
    assert_eq!(
        playstate::record_playback_progress_batch(pool, &[heartbeat(201, 0)])
            .await
            .unwrap(),
        [user]
    );
    assert_eq!(
        playstate::get(pool, user, copy)
            .await
            .unwrap()
            .unwrap()
            .playback_position_ticks,
        201
    );
    // Even a switch to a copy with the same data key invalidates the old item ID.
    for current in [Some(copy), None] {
        let now_playing = match current {
            Some(_) => playstate::NowPlaying::Start {
                position: None,
                capabilities: None,
            },
            None => playstate::NowPlaying::Stop { capabilities: None },
        };
        playstate::commit_report(
            pool,
            playstate::ReportWrite {
                session_id: &session,
                item_id: copy,
                now_playing,
                previous: None,
                history: None,
                activity: None,
                tracks: None,
            },
        )
        .await
        .unwrap();
        assert!(
            playstate::record_playback_progress_batch(pool, &[heartbeat(300, 1)])
                .await
                .unwrap()
                .is_empty()
        );
        let state = playstate::get(pool, user, movie).await.unwrap().unwrap();
        assert_eq!(state.playback_position_ticks, 201);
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

    // When multiple imported rows share a key the selected position and
    // version must come from the same snapshot, independent of input order.
    let mut resumed = imported(copy, Some(newer + Duration::seconds(1)));
    resumed.played = false;
    resumed.playback_position_ticks = 500;
    resumed.hide_from_resume = Some(false);
    playstate::merge_imported_user_data_batch(pool, user, &[imported(movie, Some(newer)), resumed])
        .await
        .unwrap();
}

async fn check_resume_queries(pool: &PgPool) {
    // A single statement selects and hydrates the page, plus a separate count.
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
        .find(|s| s.contains("ORDER BY paged.ord") && s.contains("run_time_ticks"))
        .unwrap();
    assert!(
        lite.contains("user_item_data") && lite.contains("ORDER BY paged.ord"),
        "{lite}"
    );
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
    assert_eq!(statements.len(), 2, "{statements:#?}");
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
    item.extra_data = json!({"entity": true});
    item.official_rating = Some("R".into());
    let movie = items::insert(&pool, &item).await.unwrap();
    crate::common::set_artwork(
        &pool,
        movie,
        &[("Primary", "poster"), ("Backdrop", "backdrop")],
    )
    .await;
    item.library_id = second;
    item.path = Some(format!("/media/{name}-copy.mkv"));
    item.official_rating = Some("PG".into());
    item.tags = json!(["Family"]);
    let copy = items::insert(&pool, &item).await.unwrap();
    crate::common::set_artwork(
        &pool,
        copy,
        &[("Primary", "poster"), ("Backdrop", "backdrop")],
    )
    .await;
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
    let basic = items::MediaItemFields::BASIC;
    let page = async |fields, rating, tags: Option<&[String]>| {
        playstate::get_resume_item_page_with_policy(
            &pool,
            user,
            &libraries,
            None,
            None,
            Some(&types),
            emby_db::repo::VisibilityPolicy {
                parental_rating_limit: rating,
                blocked_tags: tags,
                tag_blocking_mode_inclusive: true,
                ..Default::default()
            },
            0,
            10,
            fields,
        )
        .await
        .unwrap()
    };
    let imported = page(basic, None, None).await;
    assert_eq!(imported.len(), 1);
    assert_eq!(imported[0].id, copy);
    playstate::update_from_user_data(&pool, user, movie, Some(550), None, None)
        .await
        .unwrap();
    pool.acquire()
        .await
        .unwrap()
        .clear_cached_statements()
        .await
        .unwrap();
    let lite = page(basic, None, None).await;
    assert_eq!(lite.len(), 1);
    let row = &lite[0];
    assert_eq!(row.id, movie);
    assert_eq!(row.media_streams, json!([]));
    assert_eq!(row.media_sources, json!([]));
    assert_eq!(row.run_time_ticks, Some(900));
    assert_eq!(row.provider_ids, json!({}));
    assert_eq!(row.image_tags, json!({"Primary":"poster"}));
    assert_eq!(row.backdrop_image_tags, json!(["backdrop"]));
    assert_eq!(row.extra_data, json!({"entity": true, "version": true}));
    assert_eq!(
        playstate::count_resume_items_with_policy(
            &pool,
            user,
            &libraries,
            None,
            None,
            Some(&types),
            emby_db::repo::VisibilityPolicy {
                tag_blocking_mode_inclusive: true,
                ..Default::default()
            },
        )
        .await
        .unwrap(),
        1
    );
    check_resume_queries(&pool).await;

    // Both copies expose the same content key. A detail read can use it
    // without traversing the version and entity tables a second time.
    assert_eq!(row.content_id, imported[0].content_id);
    let progress = playstate::get_by_content_id(&pool, user, row.content_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(progress.playback_position_ticks, 550);
    assert!(
        playstate::get_by_content_id(&pool, Uuid::new_v4(), row.content_id)
            .await
            .unwrap()
            .is_none()
    );
    let capture = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_lazy_with(pool.connect_options().as_ref().clone());
    let data = playstate::get_by_content_ids(&capture, user, vec![row.content_id, -1])
        .await
        .unwrap();
    assert_eq!(data.len(), 1);
    assert_eq!(data[&row.content_id].playback_position_ticks, 550);
    assert!(
        playstate::get_by_content_ids(&capture, Uuid::new_v4(), vec![row.content_id])
            .await
            .unwrap()
            .is_empty()
    );
    let batches: Vec<(String, i64)> = sqlx::query_as(
        "SELECT statement, custom_plans + generic_plans FROM pg_prepared_statements
         WHERE statement NOT LIKE '%pg_prepared_statements%'",
    )
    .fetch_all(&capture)
    .await
    .unwrap();
    assert_eq!(batches.len(), 1, "{batches:?}");
    let (batch, executions) = &batches[0];
    assert_eq!(*executions, 2);
    assert!(
        batch.contains("user_item_data") && batch.contains("content_id") && batch.contains("ANY("),
        "{batch}"
    );
    assert!(
        !batch.contains("JOIN")
            && !batch.contains("media_versions")
            && !batch.contains("media_entities"),
        "{batch}"
    );
    capture.close().await;
    let lookup: String = sqlx::query_scalar(
        "SELECT statement FROM pg_prepared_statements
         WHERE statement ILIKE '%user_item_data%' AND statement NOT ILIKE '%media_entities%'
           AND statement NOT LIKE '%pg_prepared_statements%'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(
        !lookup.contains("JOIN") && !lookup.contains("media_versions"),
        "{lookup}"
    );

    let with_ids = page(
        items::MediaItemFields {
            provider_ids: true,
            ..basic
        },
        None,
        None,
    )
    .await;
    assert_eq!(with_ids[0].provider_ids, item.provider_ids);
    assert_eq!(with_ids[0].media_streams, json!([]));
    assert_eq!(with_ids[0].media_sources, json!([]));
    let full = page(Default::default(), None, None).await;
    assert_eq!(full[0].provider_ids, item.provider_ids);
    assert_eq!(full.len(), 1);
    assert_eq!(full[0].id, movie);
    assert_eq!(full[0].media_streams, item.media_streams);
    let family = [String::from(" FAMILY ")];
    for (rating, tags, expected) in [
        (None, Some(family.as_slice()), vec![copy]),
        (Some(5), Some(family.as_slice()), vec![copy]),
        (Some(1), None, vec![]),
    ] {
        let rows = page(basic, rating, tags).await;
        assert_eq!(rows.iter().map(|row| row.id).collect::<Vec<_>>(), expected);
        let total = playstate::count_resume_items_with_policy(
            &pool,
            user,
            &libraries,
            None,
            None,
            Some(&types),
            emby_db::repo::VisibilityPolicy {
                parental_rating_limit: rating,
                blocked_tags: tags,
                tag_blocking_mode_inclusive: true,
                ..Default::default()
            },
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
    let rows = page(basic, None, None).await;
    assert_eq!(
        rows.iter().map(|row| row.id).collect::<Vec<_>>(),
        [next_id, movie]
    );
    let second_page = playstate::get_resume_item_page_with_policy(
        &pool,
        user,
        &libraries,
        Some(second),
        None,
        None,
        Default::default(),
        0,
        1,
        Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(second_page.len(), 1);
    assert_eq!(second_page[0].id, copy);
}
