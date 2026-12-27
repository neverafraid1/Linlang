use crate::common::{empty_media_insert, insert_test_library, test_pool, test_pool_with_size};
use emby_core::error::AppError;
use emby_db::repo::{collections, images, items, users};
use serde_json::json;
use sqlx::Row;
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn media_item_projection_lite_vs_full_and_tx_backend_pid() {
    let pool = test_pool().await;
    let tx = emby_db::begin_tx(&pool).await.unwrap();
    let pid = tx.backend_pid().await.unwrap();
    assert!(pid > 0);
    let active: bool = sqlx::query_scalar(
        "SELECT EXISTS (
            SELECT 1 FROM pg_stat_activity
            WHERE pid = $1 AND pid <> pg_backend_pid()
              AND datname = current_database() AND xact_start IS NOT NULL
        )",
    )
    .bind(pid)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(active, "no transaction on backend {pid}");
    assert_eq!(tx.backend_pid().await.unwrap(), pid);
    tx.rollback().await.unwrap();

    let name = format!("projection-{}", Uuid::new_v4());
    let library = insert_test_library(&pool, &name, "movies").await;
    let mut movie = empty_media_insert(name.clone(), "Movie", library);
    movie.path = Some(format!("/media/{name}.mkv"));
    movie.date_modified = Some(movie.date_created);
    movie.premiere_date = Some(movie.date_created - chrono::Duration::days(10));
    movie.end_date = Some(movie.date_created - chrono::Duration::days(5));
    movie.run_time_ticks = Some(111);
    movie.video_codec = Some("h264".into());
    movie.audio_codec = Some("aac".into());
    movie.width = Some(1920);
    movie.height = Some(1080);
    movie.is_locked = true;
    movie.tmdb_collection_id = Some("123".into());
    movie.tmdb_collection_name = Some("Collection".into());
    movie.provider_ids = json!({"Tmdb": crate::common::unique_tmdb_id().to_string()});
    movie.image_tags = json!({"Primary": "poster"});
    movie.backdrop_image_tags = json!(["backdrop"]);
    movie.extra_data = json!({"entity": true, "shared": "entity"});
    movie.media_sources = json!([{"RunTimeTicks": 222}]);
    movie.media_streams = json!([{"Type": "Video"}]);
    movie.people = json!([{"Name": "Actor"}]);
    movie.genres = json!(["Drama"]);
    movie.studios = json!([{"Name": "Studio"}]);
    movie.tags = json!(["Tag"]);
    movie.chapters = json!([{"StartPositionTicks": 10}]);
    movie.external_urls = json!([{"Url": "https://example.org/movie"}]);
    movie.remote_trailers = json!([{"Url": "https://example.org/trailer"}]);
    movie.locked_fields = json!(["Name"]);
    let id = items::insert(&pool, &movie).await.unwrap();
    sqlx::query(
        "UPDATE media_versions SET extra_data = $2, date_modified = date_modified + INTERVAL '1 day'
         WHERE id = $1",
    )
    .bind(id)
    .bind(json!({"version": true, "shared": "version"}))
    .execute(&pool)
    .await
    .unwrap();

    // Compare each batch projection with the independent single-item query.
    let reference = items::get_by_id(&pool, id).await.unwrap().unwrap();
    assert_eq!(reference.provider_ids, movie.provider_ids);
    assert_eq!(reference.image_tags, movie.image_tags);
    assert_eq!(reference.backdrop_image_tags, movie.backdrop_image_tags);
    assert_eq!(reference.media_source_run_time_ticks, Some(222));
    assert_eq!(
        reference.extra_data,
        json!({"entity": true, "version": true, "shared": "version"})
    );
    for lite in [true, false] {
        let rows = items::get_by_ids_projected(&pool, &[id, id, 0], lite)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        macro_rules! assert_shared {
            ($($field:ident),+ $(,)?) => {
                $(assert_eq!(row.$field, reference.$field, "{} (lite={lite})", stringify!($field));)+
            };
        }
        assert_shared!(
            id,
            entity_id,
            presentation_id,
            guid,
            etag,
            name,
            original_title,
            sort_name,
            r#type,
            parent_id,
            series_id,
            season_id,
            index_number,
            parent_index_number,
            production_year,
            community_rating,
            official_rating,
            date_created,
            date_modified,
            premiere_date,
            end_date,
            run_time_ticks,
            is_folder,
            path,
            library_id,
            overview,
            tagline,
            video_codec,
            audio_codec,
            width,
            height,
            average_frame_rate,
            container,
            size,
            media_source_run_time_ticks,
            provider_ids,
            image_tags,
            backdrop_image_tags,
            extra_data,
            is_locked,
            tmdb_collection_id,
            tmdb_collection_name,
            strm_target,
            intro_start_ticks,
            intro_end_ticks,
            credits_start_ticks,
        );
        let empty = json!([]);
        for (actual, populated) in [
            (&row.media_sources, &movie.media_sources),
            (&row.media_streams, &movie.media_streams),
            (&row.people, &movie.people),
            (&row.genres, &movie.genres),
            (&row.studios, &movie.studios),
            (&row.tags, &movie.tags),
            (&row.chapters, &movie.chapters),
            (&row.external_urls, &movie.external_urls),
            (&row.remote_trailers, &movie.remote_trailers),
            (&row.locked_fields, &movie.locked_fields),
        ] {
            assert_eq!(actual, if lite { &empty } else { populated });
        }
    }
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn image_reference_generic_plans_use_people_image_path_idx() {
    // pg_prepared_statements is session-local. Capture both repository queries on one connection.
    let pool = test_pool_with_size(1).await;
    images::unreferenced_paths(&pool, &["/tmp/candidate.jpg".into()])
        .await
        .unwrap();
    images::list_all_referenced_paths(&pool).await.unwrap();
    let statements: Vec<String> = sqlx::query_scalar(
        "SELECT statement FROM pg_prepared_statements
         WHERE statement ILIKE '%people%' AND statement ILIKE '%image_path%'
           AND statement NOT LIKE '%pg_prepared_statements%'",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        statements.len(),
        2,
        "expected both image queries: {statements:#?}"
    );

    let mut tx = pool.begin().await.unwrap();
    sqlx::raw_sql("SET LOCAL enable_seqscan = off; SET LOCAL plan_cache_mode = force_generic_plan")
        .execute(&mut *tx)
        .await
        .unwrap();
    for sql in statements {
        // Use the simple protocol so EXPLAIN sees the original placeholders without bind values.
        let plan = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "EXPLAIN (GENERIC_PLAN, COSTS OFF) {sql}"
        )))
        .fetch_all(&mut *tx)
        .await
        .unwrap()
        .iter()
        .map(|row| row.get::<&str, _>(0))
        .collect::<Vec<_>>()
        .join("\n");
        assert!(
            plan.contains("people_image_path_idx"),
            "expected people_image_path_idx for {sql}\n{plan}"
        );
    }
    tx.rollback().await.unwrap();
}

async fn assert_movie_artwork(pool: &sqlx::PgPool, entity: i64, expected: &[&str]) {
    // Read the index slots and both published tag sets from the same snapshot.
    let (indices, tags, backdrops, primary): (
        Vec<i32>,
        Vec<String>,
        serde_json::Value,
        serde_json::Value,
    ) = sqlx::query_as(
        "SELECT array_agg(i.image_index ORDER BY i.image_index),
                array_agg(i.tag ORDER BY i.image_index), e.backdrop_image_tags, e.image_tags
         FROM media_entities e JOIN images i ON i.owner_id = e.id AND i.owner_type = 'Entity'
         WHERE e.id = $1 AND i.image_type = 'Backdrop' GROUP BY e.id",
    )
    .bind(entity)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(indices, (0..expected.len() as i32).collect::<Vec<_>>());
    assert_eq!(tags, expected);
    assert_eq!(backdrops, json!(expected));
    assert_eq!(primary, json!({"Primary": "poster"}));
}

// Hold the second collection so deletion pauses after locking the first.
// A race alone can pass even with inverted locks if one writer wins early.
async fn check_delete_locks(
    pool: &sqlx::PgPool,
    uid: Uuid,
    first: i64,
    barrier: &tokio::sync::Barrier,
) {
    let second = collections::insert(pool, &format!("second-{uid}"), Some(uid), false)
        .await
        .unwrap();
    assert!(first < second);
    let mut gate = pool.begin().await.unwrap();
    let blocker: i32 =
        sqlx::query_scalar("SELECT pg_backend_pid() FROM collections WHERE id = $1 FOR UPDATE")
            .bind(second)
            .fetch_one(&mut *gate)
            .await
            .unwrap();
    barrier.wait().await;
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let blocked: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)))",
            )
            .bind(blocker)
            .fetch_one(pool)
            .await
            .unwrap();
            if blocked {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }).await.expect("user deletion did not wait for its second collection");

    // FOR UPDATE on each owner must block KEY SHARE. Neither image may be locked yet.
    let available: (bool, bool) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM users WHERE id = $1 FOR KEY SHARE SKIP LOCKED),
                EXISTS (SELECT 1 FROM collections WHERE id = $2 FOR KEY SHARE SKIP LOCKED)",
    )
    .bind(uid)
    .bind(first)
    .fetch_one(&mut *gate)
    .await
    .unwrap();
    assert_eq!(available, (false, false));
    sqlx::query(
        "SELECT ui.id, i.id FROM user_images ui CROSS JOIN images i
         WHERE ui.user_id = $1 AND i.owner_type = 'Collection' AND i.owner_id = $2
         FOR UPDATE NOWAIT",
    )
    .bind(uid)
    .bind(first)
    .fetch_one(&mut *gate)
    .await
    .expect("image locked before all collection owners");
    gate.commit().await.unwrap();
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn images_compaction_reference_checks_and_user_collection_lock_order() {
    let pool = test_pool().await;
    let name = format!("artwork-{}", Uuid::new_v4());
    let library = insert_test_library(&pool, &name, "movies").await;
    let entity: i64 = sqlx::query_scalar(
        "INSERT INTO media_entities (name, type, library_id) VALUES ($1, 'Movie', $2) RETURNING id",
    )
    .bind(&name)
    .bind(library)
    .fetch_one(&pool)
    .await
    .unwrap();
    let path = |tag: &str| format!("/tmp/{name}-{tag}.jpg");
    for (kind, index, tag) in [
        ("Backdrop", 0, "a"),
        ("Backdrop", 1, "b"),
        ("Backdrop", 2, "c"),
        ("Primary", 0, "poster"),
    ] {
        let slot = images::upsert_owner_image(
            &pool,
            "Entity",
            entity,
            kind,
            None,
            &path(tag),
            tag,
            None,
            None,
            42,
            "jpg",
        )
        .await
        .unwrap();
        assert_eq!(slot, index);
    }
    assert_movie_artwork(&pool, entity, &["a", "b", "c"]).await;
    let removed = images::delete_owner_images(&pool, "Entity", entity, "Backdrop", Some(1))
        .await
        .unwrap();
    assert_eq!(removed, [path("b")]);
    assert_movie_artwork(&pool, entity, &["a", "c"]).await;
    assert!(
        images::swap_owner_image_index(&pool, "Entity", entity, "Backdrop", 0, 1)
            .await
            .unwrap()
    );
    assert_movie_artwork(&pool, entity, &["c", "a"]).await;

    let image = images::get_owner_image(&pool, "Entity", entity, "Backdrop", 0)
        .await
        .unwrap()
        .unwrap();
    for (tag, changed) in [("stale", false), ("c", true), ("c", false)] {
        assert_eq!(
            images::backfill_dimensions_if_missing(&pool, image.id, tag, &path("c"), 800, 450)
                .await
                .unwrap(),
            changed
        );
    }
    for (tag, deleted) in [("stale", false), ("c", true)] {
        assert_eq!(
            images::delete_missing_file_record(&pool, image.id, &path(tag), "Entity", entity)
                .await
                .unwrap(),
            deleted
        );
    }
    assert_movie_artwork(&pool, entity, &["a"]).await;
    let err = images::replace_entity_images(&pool, -1, &[])
        .await
        .unwrap_err();
    assert!(err.is_db_not_found(), "{err:?}");

    sqlx::query("INSERT INTO people (identity_key, name, image_path) VALUES ($1, $1, $2)")
        .bind(&name)
        .bind(path("c"))
        .execute(&pool)
        .await
        .unwrap();
    for round in 0..8 {
        let username = format!("{name}-{round}");
        let uid = users::insert(&pool, &username, "", &json!({}), &json!({}))
            .await
            .unwrap();
        let col_id = collections::insert(&pool, &username, Some(uid), false)
            .await
            .unwrap();
        images::upsert_owner_image(
            &pool,
            "Collection",
            col_id,
            "Primary",
            Some(0),
            &path("old"),
            "old",
            None,
            None,
            42,
            "jpg",
        )
        .await
        .unwrap();
        for tag in ["previous", "avatar"] {
            images::upsert_user_image(
                &pool,
                uid,
                "Primary",
                None,
                &path(tag),
                tag,
                None,
                None,
                42,
                "jpg",
            )
            .await
            .unwrap();
        }
        assert_eq!(
            images::delete_user_images(&pool, uid, "Primary", Some(0))
                .await
                .unwrap(),
            [path("previous")]
        );
        let avatars = images::list_user_primary_images(&pool, &[uid])
            .await
            .unwrap();
        assert_eq!(avatars.len(), 1);
        assert_eq!(avatars[0].tag, "avatar");
        let candidates = [
            path("a"),
            path("avatar"),
            path("c"),
            path("b"),
            path("b"),
            String::new(),
        ];
        assert_eq!(
            images::unreferenced_paths(&pool, &candidates)
                .await
                .unwrap(),
            [path("b")]
        );

        let barrier = tokio::sync::Barrier::new(3);
        let (deleted, updated, ()) = tokio::join!(
            async {
                barrier.wait().await;
                users::delete(&pool, uid).await
            },
            async {
                barrier.wait().await;
                images::upsert_owner_image(
                    &pool,
                    "Collection",
                    col_id,
                    "Primary",
                    Some(0),
                    &path("new"),
                    "new",
                    None,
                    None,
                    42,
                    "jpg",
                )
                .await
            },
            async {
                if round == 0 {
                    check_delete_locks(&pool, uid, col_id, &barrier).await;
                } else {
                    barrier.wait().await;
                }
            }
        );
        let removed = deleted.unwrap_or_else(|err| panic!("delete round {round}: {err:?}"));
        let cover = match updated {
            Ok(0) => path("new"),
            Err(AppError::NotFound(_)) => path("old"),
            other => panic!("collection upsert round {round}: {other:?}"),
        };
        assert_eq!(removed, [path("avatar"), cover]);
        assert!(
            images::get_owner_image(&pool, "Collection", col_id, "Primary", 0)
                .await
                .unwrap()
                .is_none()
        );
    }
}
