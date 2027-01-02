use crate::common::{empty_media_insert, insert_test_library, test_pool, test_pool_with_size};
use emby_db::error::DbError;
use emby_db::repo::{collections, images, items, user_data_key, users};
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
    crate::common::set_artwork(
        &pool,
        id,
        &[("Primary", "poster"), ("Backdrop", "backdrop")],
    )
    .await;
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
    assert_eq!(reference.image_tags, json!({"Primary":"poster"}));
    assert_eq!(reference.backdrop_image_tags, json!(["backdrop"]));
    assert_eq!(reference.run_time_ticks, Some(222));
    assert_eq!(
        reference.extra_data,
        json!({"entity": true, "version": true, "shared": "version"})
    );
    for lite in [true, false] {
        let fields = if lite {
            items::MediaItemFields {
                provider_ids: true,
                overview: true,
                ..items::MediaItemFields::BASIC
            }
        } else {
            Default::default()
        };
        let rows = items::get_by_ids_projected(&pool, &[id, id, 0], fields)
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
            (&row.people, &reference.people),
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
         FROM catalog_entries e JOIN images i ON i.entity_id = e.id
         WHERE e.id = $1 AND i.image_type = 'Backdrop' GROUP BY e.id,e.backdrop_image_tags,e.image_tags",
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

async fn wait_for_blocked_backend(pool: &sqlx::PgPool, blocker: i32) -> i32 {
    let mut connection = pool.acquire().await.unwrap();
    crate::common::wait_for_blocked_query(&mut connection, blocker)
        .await
        .unwrap()
        .0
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
    wait_for_blocked_backend(pool, blocker).await;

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
         WHERE ui.user_id = $1 AND i.collection_id = $2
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
async fn user_delete_serializes_content_key_merge_before_playstate_locks() {
    let pool = test_pool().await;
    let name = format!("merge-{}", Uuid::new_v4());
    let uid = users::insert(&pool, &name, "", &json!({}), &json!({}))
        .await
        .unwrap();
    let collection = collections::insert(&pool, &name, Some(uid), false)
        .await
        .unwrap();
    let old = crate::common::detached_content(&pool, "Movie").await;
    let new = crate::common::detached_content(&pool, "Movie").await;
    // An existing target lets the upsert update it without an FK check on users.
    sqlx::query("INSERT INTO user_item_data (user_id, content_id) VALUES ($1, $2), ($1, $3)")
        .bind(uid)
        .bind(old)
        .bind(new)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO collection_items (collection_id, content_id) VALUES ($1, $2)")
        .bind(collection)
        .bind(old)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO user_images (user_id, image_type, path, tag)
         VALUES ($1, 'Primary', $2, 'avatar')",
    )
    .bind(uid)
    .bind(&name)
    .execute(&pool)
    .await
    .unwrap();

    // Pause deletion after it locks the user and collection, before the cascade.
    let mut gate = pool.begin().await.unwrap();
    let gate_pid = sqlx::query_scalar(
        "SELECT pg_backend_pid() FROM user_images WHERE user_id = $1 FOR UPDATE",
    )
    .bind(uid)
    .fetch_one(&mut *gate)
    .await
    .unwrap();
    let deleting = {
        let pool = pool.clone();
        tokio::spawn(async move { users::delete(&pool, uid).await })
    };
    let delete_pid = wait_for_blocked_backend(&pool, gate_pid).await;
    let (merged, unlocked) = tokio::join!(
        async { user_data_key::merge_content_keys(&pool, &[old], &[new]).await },
        async {
            wait_for_blocked_backend(&pool, delete_pid).await;
            // Release the barrier before asserting so an inverted lock order
            // actually triggers PostgreSQL's deadlock detector.
            let rows = sqlx::query(
                "SELECT content_id FROM user_item_data WHERE user_id = $1 FOR UPDATE SKIP LOCKED",
            )
            .bind(uid)
            .fetch_all(&mut *gate)
            .await
            .unwrap();
            gate.commit().await.unwrap();
            rows.len()
        }
    );
    let deleted = deleting.await.unwrap();
    merged.unwrap();
    assert_eq!(deleted.unwrap(), [name]);
    assert_eq!(
        unlocked, 2,
        "merge locked playstate before waiting for the user"
    );
    let remaining: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM user_item_data WHERE user_id = $1)
             OR EXISTS (SELECT 1 FROM collection_items WHERE collection_id = $2)",
    )
    .bind(uid)
    .bind(collection)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(!remaining);
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn content_key_merge_takes_key_share_on_each_affected_owner() {
    let pool = test_pool().await;
    let name = format!("owners-{}", Uuid::new_v4());
    let owner = async |role: &str| {
        users::insert(&pool, &format!("{name}-{role}"), "", &json!({}), &json!({}))
            .await
            .unwrap()
    };
    let source = owner("source").await;
    let target = owner("target").await;
    let collection_owner = owner("collection").await;
    let playlist_owner = owner("playlist").await;
    let unrelated = owner("unrelated").await;
    let old = crate::common::detached_content(&pool, "Movie").await;
    let new = crate::common::detached_content(&pool, "Movie").await;
    sqlx::query("INSERT INTO user_item_data (user_id, content_id) VALUES ($1, $2), ($3, $4)")
        .bind(source)
        .bind(old)
        .bind(target)
        .bind(new)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "WITH c AS (INSERT INTO collections (name, user_id) VALUES ($1, $2) RETURNING id),
              p AS (INSERT INTO playlists (name, user_id) VALUES ($1, $3) RETURNING id),
              ci AS (INSERT INTO collection_items (collection_id, content_id) SELECT id, $4 FROM c)
         INSERT INTO playlist_items (playlist_id, entry_id, content_id) SELECT id, 1, $4 FROM p",
    )
    .bind(&name)
    .bind(collection_owner)
    .bind(playlist_owner)
    .bind(old)
    .execute(&pool)
    .await
    .unwrap();

    // Hold the first playstate row so the merge is paused after locking all owners.
    let mut gate = pool.begin().await.unwrap();
    let pid = sqlx::query_scalar(
        "SELECT pg_backend_pid() FROM user_item_data WHERE user_id = $1 AND content_id = $2 FOR UPDATE",
    )
    .bind(source)
    .bind(old)
    .fetch_one(&mut *gate)
    .await
    .unwrap();
    let (merged, ()) = tokio::join!(
        async { user_data_key::merge_content_keys(&pool, &[old], &[new]).await },
        async {
            wait_for_blocked_backend(&pool, pid).await;
            let owners = [source, target, collection_owner, playlist_owner, unrelated];
            // KEY SHARE allows non-key updates, but excludes deletion until commit.
            sqlx::query("SELECT id FROM users WHERE id = ANY($1) FOR NO KEY UPDATE NOWAIT")
                .bind(&owners[..])
                .execute(&pool)
                .await
                .unwrap();
            let available: Vec<Uuid> = sqlx::query_scalar(
                "SELECT id FROM users WHERE id = ANY($1) FOR UPDATE SKIP LOCKED",
            )
            .bind(&owners[..])
            .fetch_all(&pool)
            .await
            .unwrap();
            assert_eq!(available, [unrelated]);
            gate.rollback().await.unwrap();
        }
    );
    merged.unwrap();
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn images_compaction_reference_checks_and_user_collection_lock_order() -> anyhow::Result<()> {
    use emby_db::repo::scrape_tracking::ObservedScrapeIdentity;
    let pool = test_pool().await;
    let name = format!("artwork-{}", Uuid::new_v4());
    let library = insert_test_library(&pool, &name, "movies").await;
    let mut movie = empty_media_insert(name.clone(), "Movie", library);
    movie.provider_ids = json!({"Tmdb": crate::common::unique_tmdb_id().to_string()});
    let (version, entity, _) = items::insert_with_status(&pool, &movie).await.unwrap();
    let path = |tag: &str| format!("/tmp/{name}-{tag}.jpg");
    let local = |kind: &str, file: &str, tag: &str| images::StagedImage {
        reused_blob: false,
        image_type: kind.into(),
        image_index: 0,
        path: path(file),
        tag: tag.into(),
        width: None,
        height: None,
        size: Some(42),
        format: "jpg".into(),
    };
    let artwork = [
        local("Primary", "old", "old"),
        local("Backdrop", "a", "old-a"),
        local("Backdrop", "a", "a"),
        local("Backdrop", "b", "b"),
        local("Backdrop", "c", "c"),
        local("Primary", "poster", "poster"),
    ];
    let replacements = [std::path::PathBuf::from(path("poster"))];
    let initial = items::get_by_id(&pool, version)
        .await?
        .ok_or_else(|| anyhow::anyhow!("missing movie"))?;
    let original = ObservedScrapeIdentity::from_row(&initial)?;
    let first = images::publish_local_images(
        &pool,
        entity,
        Some((version, initial.path.as_deref())),
        Some(&original),
        None,
        &artwork,
        &replacements,
    )
    .await?
    .ok_or_else(|| anyhow::anyhow!("matching local images rejected"))?;
    assert_eq!(first.0["Primary"], "poster");
    assert_eq!(first.1, ["a", "b", "c"]);
    assert!(
        images::publish_local_images(
            &pool,
            entity,
            None,
            None,
            None,
            &artwork[2..],
            &replacements,
        )
        .await?
        .is_none()
    );
    // The old path must fail even with a current identity and an authorized
    // replacement for a slot that would otherwise actually change.
    let renamed_outcome = items::migrate_renamed_file_path_in_roots(
        &pool,
        library,
        initial.path.as_deref().unwrap(),
        &format!("/media/renamed-{name}.mkv"),
    )
    .await?;
    assert_eq!(renamed_outcome.migrated_count, 1);
    assert!(
        images::publish_local_images(
            &pool,
            entity,
            Some((version, initial.path.as_deref())),
            Some(&original),
            None,
            &artwork[..1],
            &[path("old").into()],
        )
        .await?
        .is_none()
    );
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

    // A missing endpoint must not report a successful swap or leave a hole.
    for (from, to) in [(0, 2), (1, 5), (2, 0)] {
        assert!(
            !images::swap_owner_image_index(&pool, "Entity", entity, "Backdrop", from, to)
                .await
                .unwrap()
        );
        assert_movie_artwork(&pool, entity, &["c", "a"]).await;
    }
    images::upsert_owner_image(
        &pool,
        "Entity",
        entity,
        "Backdrop",
        i32::MAX,
        &path("sparse"),
        "sparse",
        None,
        None,
        42,
        "jpg",
    )
    .await
    .unwrap();
    assert!(
        images::upsert_owner_image(
            &pool,
            "Entity",
            entity,
            "Backdrop",
            None,
            &path("too far"),
            "overflow",
            None,
            None,
            42,
            "jpg"
        )
        .await
        .is_err()
    );
    for (from, to) in [(0, i32::MAX), (i32::MAX, 0)] {
        assert!(
            images::swap_owner_image_index(&pool, "Entity", entity, "Backdrop", from, to)
                .await
                .unwrap()
        );
    }
    assert_eq!(
        images::delete_owner_images(&pool, "Entity", entity, "Backdrop", Some(i32::MAX))
            .await
            .unwrap(),
        [path("sparse")]
    );
    let observed = images::get_owner_image(&pool, "Entity", entity, "Backdrop", 0)
        .await
        .unwrap()
        .unwrap();
    // A missing blob can be restored at exactly the same path and with the same tag.
    images::upsert_owner_image(
        &pool,
        "Entity",
        entity,
        "Backdrop",
        0,
        &observed.path,
        &observed.tag,
        None,
        None,
        42,
        "jpg",
    )
    .await
    .unwrap();
    assert_eq!(
        images::delete_missing_file_records(
            &pool,
            "Entity",
            entity,
            [(observed.id, observed.path)]
        )
        .await
        .unwrap(),
        0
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
    for (tag, deleted) in [("stale", 0), ("c", 1)] {
        assert_eq!(
            images::delete_missing_file_records(&pool, "Entity", entity, [(image.id, path(tag))])
                .await
                .unwrap(),
            deleted
        );
    }
    assert_movie_artwork(&pool, entity, &["a"]).await;
    // A download started for the old provider. Reidentifying the same entity
    // must invalidate both incremental and replace-all publication.
    let mut snapshot = items::get_by_id(&pool, version).await.unwrap().unwrap();
    let patch = items::MediaItemUpdate {
        provider_ids: Some(json!({"Tmdb": crate::common::unique_tmdb_id().to_string()})),
        replace_provider_ids: true,
        ..Default::default()
    };
    items::update_metadata(&pool, version, &patch)
        .await
        .unwrap();
    let current = items::get_by_id(&pool, version).await.unwrap().unwrap();
    assert_eq!(current.entity_id, entity);
    assert_ne!(current.provider_ids, snapshot.provider_ids);
    let before_identify = ObservedScrapeIdentity::from_row(&snapshot)?;
    assert!(
        images::publish_local_images(
            &pool,
            entity,
            Some((version, current.path.as_deref())),
            Some(&before_identify),
            None,
            &artwork[..1],
            &[path("old").into()],
        )
        .await?
        .is_none()
    );
    let staged = images::StagedImage {
        reused_blob: true,
        image_type: "Primary".into(),
        image_index: 0,
        tag: "new".into(),
        path: path("provider-poster"),
        width: None,
        height: None,
        size: Some(42),
        format: "jpg".into(),
    };
    // The user filled this slot while the scraper was waiting on its provider.
    assert!(
        !images::publish_scraped_image(
            &pool,
            "Entity",
            entity,
            Some(0),
            &staged,
            &current.provider_ids,
            None,
            false,
        )
        .await
        .unwrap()
    );
    let manual = images::get_owner_image(&pool, "Entity", entity, "Primary", 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(manual.tag, "poster");
    for (row, allowed) in [(&snapshot, false), (&current, true)] {
        assert_eq!(
            images::publish_scraped_image(
                &pool,
                "Entity",
                entity,
                Some(0),
                &staged,
                &row.provider_ids,
                None,
                true,
            )
            .await
            .unwrap(),
            allowed
        );
        let row_identity = ObservedScrapeIdentity::from_row(row)?;
        let before_slots = images::entity_image_slots(&pool, entity).await?;
        assert_eq!(
            images::replace_unchanged_entity_images(
                &pool,
                row,
                &row_identity,
                std::slice::from_ref(&staged),
                &before_slots,
            )
            .await
            .unwrap()
            .is_some(),
            allowed
        );
        let poster = images::get_owner_image(&pool, "Entity", entity, "Primary", 0)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(poster.tag, if allowed { "new" } else { "poster" });
    }
    // Hierarchy coordinate drift must also invalidate both publish_scraped_image and replace_unchanged_entity_images.
    let mut drifted_identity =
        emby_db::repo::scrape_tracking::ObservedScrapeIdentity::from_row(&current).unwrap();
    drifted_identity.index_number = Some(999);
    assert!(
        !images::publish_scraped_image(
            &pool,
            "Entity",
            entity,
            Some(0),
            &staged,
            &current.provider_ids,
            Some(&drifted_identity),
            true,
        )
        .await
        .unwrap()
    );
    let before_drifted = images::entity_image_slots(&pool, entity).await?;
    assert!(
        images::replace_unchanged_entity_images(
            &pool,
            &current,
            &drifted_identity,
            std::slice::from_ref(&staged),
            &before_drifted,
        )
        .await
        .unwrap()
        .is_none()
    );
    let poster = || images::get_owner_image(&pool, "Entity", entity, "Primary", 0);
    let stable = poster().await.unwrap().unwrap();
    let current_identity = ObservedScrapeIdentity::from_row(&current)?;
    let before_stable = images::entity_image_slots(&pool, entity).await?;
    let replacement = images::replace_unchanged_entity_images(
        &pool,
        &current,
        &current_identity,
        std::slice::from_ref(&staged),
        &before_stable,
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!replacement.changed);
    assert!(replacement.removed_paths.is_empty());
    assert_eq!(poster().await.unwrap().unwrap().id, stable.id);
    // If the same bytes repaired a missing blob, a stale deletion must fail.
    let mut repaired = staged;
    repaired.reused_blob = false;
    let before_repair = images::entity_image_slots(&pool, entity).await?;
    assert!(
        images::replace_unchanged_entity_images(
            &pool,
            &current,
            &current_identity,
            std::slice::from_ref(&repaired),
            &before_repair,
        )
        .await
        .unwrap()
        .unwrap()
        .changed
    );
    assert_ne!(poster().await.unwrap().unwrap().id, stable.id);
    assert_eq!(
        images::delete_missing_file_records(&pool, "Entity", entity, [(stable.id, stable.path)])
            .await
            .unwrap(),
        0
    );
    let collection = collections::insert(&pool, &name, None, false)
        .await
        .unwrap();
    let provider = json!({"Tmdb":crate::common::unique_tmdb_id().to_string()});
    assert!(
        collections::identify_unlocked(&pool, collection, &provider)
            .await
            .unwrap()
    );
    let stale = json!({"Tmdb":crate::common::unique_tmdb_id().to_string()});
    for (source, replace, allowed) in [
        (&stale, true, false),
        (&provider, false, true),
        (&provider, false, false),
    ] {
        assert_eq!(
            images::publish_scraped_image(
                &pool,
                "Collection",
                collection,
                Some(0),
                &repaired,
                source,
                None,
                replace,
            )
            .await
            .unwrap(),
            allowed
        );
    }
    sqlx::query("DELETE FROM collections WHERE id=$1")
        .bind(collection)
        .execute(&pool)
        .await
        .unwrap();
    snapshot.entity_id = -1;
    let missing_identity = ObservedScrapeIdentity::from_row(&snapshot)?;
    let empty_slots = images::entity_image_slots(&pool, -1).await?;
    let Err(err) = images::replace_unchanged_entity_images(
        &pool,
        &snapshot,
        &missing_identity,
        &[],
        &empty_slots,
    )
    .await
    else {
        panic!("expected missing entity image replacement to fail");
    };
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
        let avatar_revision = async || {
            sqlx::query_scalar::<_, String>("SELECT xmin::text FROM user_images WHERE user_id=$1 AND image_type='Primary' AND image_index=0")
                .bind(uid).fetch_one(&pool).await.unwrap()
        };
        let before = avatar_revision().await;
        for width in [None, Some(100)] {
            images::upsert_user_image(
                &pool,
                uid,
                "Primary",
                0,
                &path("avatar"),
                "avatar",
                width,
                None,
                42,
                "jpg",
            )
            .await
            .unwrap();
            assert_eq!(avatar_revision().await == before, width.is_none());
        }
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
            Err(DbError::NotFound(_)) => path("old"),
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
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn playlists_duplicate_entries_visibility_and_repeated_id_reorder() {
    use emby_db::repo::{
        playlists::{self, PlaylistUpsertOutcome},
        user_data_key::ResolvedMediaRef,
    };

    let pool = test_pool_with_size(1).await;
    let name = format!("playlist-{}", Uuid::new_v4());
    let user = users::insert(&pool, &name, "", &json!({}), &json!({}))
        .await
        .unwrap();
    let library = insert_test_library(&pool, &name, "movies").await;
    let movie = async |rating: &str, tag: &str| {
        let mut item = empty_media_insert(format!("{name}-{tag}"), "Movie", library);
        item.path = Some(format!("/media/{name}-{tag}.mkv"));
        item.official_rating = Some(rating.into());
        item.tags = json!([tag]);
        items::insert(&pool, &item).await.unwrap()
    };
    let v1 = movie("PG", "Family").await;
    let v2 = movie("R", "Drama").await;
    // Exercise the partial source-identity index and visibility predicates on generic plans.
    sqlx::query("SET plan_cache_mode = force_generic_plan")
        .execute(&pool)
        .await
        .unwrap();
    let (playlist_id, count) =
        playlists::insert_with_items(&pool, &name, user, Some("Video"), &[v1, v2, v1])
            .await
            .unwrap();
    assert_eq!(count, 3);
    let extra = playlists::insert(&pool, "Not requested", user, None)
        .await
        .unwrap();
    let sort = emby_db::repo::SortSpec::parse(None, None);
    let (selected, _) = playlists::folder_page(
        &pool,
        &playlists::FolderScope {
            user_id: user,
            requested: Some(&[playlist_id, playlist_id]),
            excluded: &[],
            authorized_versions: None,
        },
        None,
        &sort,
        0,
        None,
    )
    .await
    .unwrap();
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0].id, playlist_id);
    assert_eq!(selected[0].name, name);
    assert!(
        playlists::folder_page(
            &pool,
            &playlists::FolderScope {
                user_id: user,
                requested: Some(&[extra]),
                excluded: &[extra.to_string()],
                authorized_versions: None,
            },
            None,
            &sort,
            0,
            None,
        )
        .await
        .unwrap()
        .0
        .is_empty()
    );
    assert!(
        playlists::folder_page(
            &pool,
            &playlists::FolderScope {
                user_id: Uuid::new_v4(),
                requested: Some(&[playlist_id]),
                excluded: &[],
                authorized_versions: None,
            },
            None,
            &sort,
            0,
            None,
        )
        .await
        .unwrap()
        .0
        .is_empty()
    );
    let authorized_versions = [v1];
    let scope = playlists::FolderScope {
        user_id: user,
        requested: None,
        excluded: &[],
        authorized_versions: Some(&authorized_versions),
    };
    for limit in [0, 1] {
        let (page, total) = playlists::folder_page(&pool, &scope, None, &sort, 0, Some(limit))
            .await
            .unwrap();
        assert_eq!(total, 1);
        assert_eq!(page.len(), limit as usize);
        if limit > 0 {
            assert_eq!(page[0].id, playlist_id);
        }
    }
    let labels = playlists::folder_names(&pool, &scope).await.unwrap();
    assert_eq!(labels.as_slice(), std::slice::from_ref(&name));
    let keys = labels
        .into_iter()
        .map(|label| (label, json!("sorted")))
        .collect();
    let (page, total) = playlists::folder_page(&pool, &scope, Some(keys), &sort, 0, Some(1))
        .await
        .unwrap();
    assert_eq!(total, 1);
    assert_eq!(page[0].id, playlist_id);
    let counts = playlists::visible_item_counts(
        &pool,
        &[playlist_id, extra],
        &[library],
        emby_db::repo::VisibilityPolicy {
            parental_rating_limit: Some(5),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(counts.get(&playlist_id), Some(&2));
    assert!(!counts.contains_key(&extra));
    playlists::delete(&pool, extra).await.unwrap();
    let entries = playlists::get_visible_items_page_with_policy(
        &pool,
        playlist_id,
        &[library],
        emby_db::repo::VisibilityPolicy::default(),
        0,
        10,
    )
    .await
    .unwrap();
    let (e1, e2, e3) = (
        entries[0].entry_id,
        entries[1].entry_id,
        entries[2].entry_id,
    );
    assert!(e1 < e2 && e2 < e3);
    assert_eq!(
        entries
            .iter()
            .map(|e| (e.entry_id, e.item_id))
            .collect::<Vec<_>>(),
        [(e1, v1), (e2, v2), (e3, v1)]
    );

    let tags = [String::from("  FAMILY ")];
    for (rating, policy, inclusive, expected) in [
        (Some(5), None, false, vec![(e1, v1), (e3, v1)]),
        (None, Some(tags.as_slice()), true, vec![(e1, v1), (e3, v1)]),
        (None, Some(tags.as_slice()), false, vec![(e2, v2)]),
        (Some(5), Some(tags.as_slice()), false, vec![]),
    ] {
        let vis_policy = emby_db::repo::VisibilityPolicy {
            parental_rating_limit: rating,
            blocked_tags: policy,
            tag_blocking_mode_inclusive: inclusive,
            ..Default::default()
        };
        let page = playlists::get_visible_items_page_with_policy(
            &pool,
            playlist_id,
            &[library],
            vis_policy,
            0,
            10,
        )
        .await
        .unwrap();
        let total = playlists::get_visible_item_count_with_policy(
            &pool,
            playlist_id,
            &[library],
            vis_policy,
        )
        .await
        .unwrap();
        assert_eq!(total, expected.len() as i64);
        assert!(page.iter().all(|row| row.total_record_count == total));
        assert_eq!(
            page.iter()
                .map(|row| (row.entry_id, row.item_id))
                .collect::<Vec<_>>(),
            expected
        );
    }

    // Move e3 to the front, verify no-op at same index, then move e3 back to the end.
    assert!(
        playlists::move_visible_entry(
            &pool,
            playlist_id,
            e3,
            0,
            &[library],
            emby_db::repo::VisibilityPolicy::default(),
        )
        .await
        .unwrap()
    );
    assert!(
        !playlists::move_visible_entry(
            &pool,
            playlist_id,
            e3,
            0,
            &[library],
            emby_db::repo::VisibilityPolicy::default(),
        )
        .await
        .unwrap()
    );
    assert!(
        playlists::move_visible_entry(
            &pool,
            playlist_id,
            e3,
            2,
            &[library],
            emby_db::repo::VisibilityPolicy::default(),
        )
        .await
        .unwrap()
    );
    let reordered = playlists::get_visible_items_page_with_policy(
        &pool,
        playlist_id,
        &[library],
        emby_db::repo::VisibilityPolicy::default(),
        0,
        10,
    )
    .await
    .unwrap();
    assert_eq!(
        reordered.iter().map(|e| e.entry_id).collect::<Vec<_>>(),
        [e1, e2, e3]
    );

    // Remove just one duplicate, then append more than the former batch size.
    playlists::remove_entries(&pool, playlist_id, &[e1])
        .await
        .unwrap();
    let added = playlists::add_items(&pool, playlist_id, &vec![v2; 1_001])
        .await
        .unwrap();
    assert_eq!(added, 1_001);
    // Creation and append bind only the playlist and one content array, regardless of length.
    let inserts: Vec<(i32, i64)> = sqlx::query_as(
        "SELECT cardinality(parameter_types), generic_plans FROM pg_prepared_statements
         WHERE statement LIKE 'INSERT INTO %playlist_items%'",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(inserts, [(2, 2)]);
    let appended = playlists::get_visible_items_page_with_policy(
        &pool,
        playlist_id,
        &[library],
        emby_db::repo::VisibilityPolicy::default(),
        0,
        2_000,
    )
    .await
    .unwrap();
    assert_eq!(appended.len(), 1_003);
    assert_eq!((appended[0].entry_id, appended[1].entry_id), (e2, e3));
    let last = appended.last().unwrap();
    assert!(last.entry_id > e3);
    assert_eq!(last.item_id, v2);

    let import = async |name: &str, refs: &[ResolvedMediaRef], replace, incomplete| {
        playlists::upsert_imported_with_refs(
            &pool,
            user,
            "server",
            "source",
            name,
            Some("Video"),
            refs,
            replace,
            incomplete,
        )
        .await
        .unwrap()
    };
    let original = [ResolvedMediaRef::local(v1)];
    let created = import("Original", &original, false, false).await;
    let id = playlists::find_by_source_identity(&pool, user, "server", "source")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        created,
        PlaylistUpsertOutcome::Created {
            id,
            member_count: 1,
            deferred_count: 0
        }
    );
    assert_eq!(
        import("Skipped", &[], false, false).await,
        PlaylistUpsertOutcome::SkippedExisting { id }
    );
    assert_eq!(
        import("Incomplete", &[], true, true).await,
        PlaylistUpsertOutcome::PreservedIncomplete { id }
    );
    assert_eq!(
        import("Missing", &[ResolvedMediaRef::local(-1)], true, false).await,
        PlaylistUpsertOutcome::PreservedIncomplete { id }
    );
    assert_eq!(
        playlists::get_by_id(&pool, id).await.unwrap().unwrap().name,
        "Original"
    );
    let preserved = playlists::get_visible_items_page_with_policy(
        &pool,
        id,
        &[library],
        emby_db::repo::VisibilityPolicy::default(),
        0,
        10,
    )
    .await
    .unwrap();
    assert_eq!(preserved.len(), 1);
    assert_eq!(preserved[0].item_id, v1);

    let tmdb = crate::common::unique_tmdb_id().to_string();
    let key = format!("movie:tmdb:{tmdb}");
    let deferred = ResolvedMediaRef::DeferredProviderKey {
        canonical_key: key.clone(),
        media_type: "Movie".into(),
        lookup_providers: vec![("tmdb".into(), tmdb.clone())],
        item_providers: vec![("tmdb".into(), tmdb)],
        parent_index_number: None,
        index_number: None,
        index_number_end: None,
    };
    let replacement = [
        ResolvedMediaRef::local(v2),
        deferred,
        ResolvedMediaRef::local(v2),
    ];
    assert_eq!(
        import("Replacement", &replacement, true, false).await,
        PlaylistUpsertOutcome::Replaced {
            id,
            member_count: 3,
            deferred_count: 1
        }
    );
    assert_eq!(
        playlists::get_by_id(&pool, id).await.unwrap().unwrap().name,
        "Replacement"
    );
    let visible_replaced = playlists::get_visible_items_page_with_policy(
        &pool,
        id,
        &[library],
        emby_db::repo::VisibilityPolicy::default(),
        0,
        10,
    )
    .await
    .unwrap();
    assert_eq!(
        visible_replaced
            .iter()
            .map(|e| e.item_id)
            .collect::<Vec<_>>(),
        [v2, v2]
    );
    let replaced: Vec<(i64, i64, Option<i64>)> = sqlx::query_as(
        "SELECT p.entry_id, p.content_id,
                (SELECT e.primary_version_id FROM media_entities e
                 WHERE e.content_id = p.content_id AND e.primary_version_id IS NOT NULL
                 ORDER BY e.date_created ASC, e.id ASC LIMIT 1)
         FROM playlist_items p
         WHERE p.playlist_id = $1
         ORDER BY p.sort_order, p.entry_id",
    )
    .bind(id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        replaced.iter().map(|e| e.2).collect::<Vec<_>>(),
        [Some(v2), None, Some(v2)]
    );
    assert!(replaced.iter().all(|e| e.0 != preserved[0].entry_id));
    assert_eq!(
        playlists::remove_entries(&pool, id, &[preserved[0].entry_id])
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        replaced[1].1,
        crate::common::content_for_alias(&pool, &key).await
    );
}
