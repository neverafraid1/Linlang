//! PostgreSQL regression coverage for catalog lookups, TV folders and Next Up.

use crate::common::{empty_media_insert, insert_test_library, test_pool_with_size, unique_tmdb_id};
use anyhow::Result;
use chrono::Utc;
use emby_db::repo::{VisibilityPolicy, items, playstate, users};
use serde_json::json;
use sqlx::{PgPool, Row};
use uuid::Uuid;

struct Show {
    series: i64,
    season: i64,
    episodes: Vec<i64>,
    name: String,
    path: String,
    tmdb: String,
}

async fn insert_show(pool: &PgPool, library: i64) -> Result<Show> {
    let tmdb = unique_tmdb_id().to_string();
    let name = format!("Series {tmdb}");
    let path = format!("/media/{name}");
    let mut show = empty_media_insert(name.clone(), "Series", library);
    show.path = Some(path.clone());
    show.is_folder = true;
    show.is_synthetic = true;
    show.production_year = Some(2024);
    show.provider_ids = json!({"Tmdb": tmdb});
    let series = items::insert(pool, &show).await?;
    let mut folder = empty_media_insert("Season 1".into(), "Season", library);
    folder.is_folder = true;
    folder.is_synthetic = true;
    folder.path = None;
    folder.series_id = Some(series);
    folder.parent_id = Some(series);
    folder.index_number = Some(1);
    let season = items::insert(pool, &folder).await?;

    let mut episodes = Vec::new();
    for n in 1..=3 {
        let mut ep = empty_media_insert(format!("S01E0{n}"), "Episode", library);
        ep.path = Some(format!("{path}/{}.mkv", ep.name));
        ep.parent_id = Some(season);
        ep.series_id = Some(series);
        ep.season_id = Some(season);
        ep.parent_index_number = Some(1);
        ep.index_number = Some(n);
        ep.run_time_ticks = Some(i64::from(n) * 100);
        ep.provider_ids = json!({"Tmdb": unique_tmdb_id().to_string()});
        if n == 2 {
            ep.people = json!([{"Name": "Guest", "Type": "Actor"}]);
        }
        if n == 3 {
            ep.tags = json!(["BlockedTags"]);
            ep.official_rating = Some("R".into());
            ep.width = Some(3840);
            ep.media_streams = json!([{"Type":"Video", "VideoRange":"HDR"}]);
        }
        episodes.push(items::insert(pool, &ep).await?);
    }
    Ok(Show {
        series,
        season,
        episodes,
        name,
        path,
        tmdb,
    })
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn lookup_projections_cyclic_ancestors_scanner_keyset_and_similar_items_generic_plan()
-> Result<()> {
    // One session keeps the repository's actual prepared SQL available for EXPLAIN.
    let pool = test_pool_with_size(1).await;
    let library = insert_test_library(&pool, "Lookup", "mixed").await;
    let mut movie = empty_media_insert("First".into(), "Movie", library);
    let dir = format!("/media/{library}_100%");
    let path = format!("{dir}/one.mkv");
    movie.path = Some(path.clone());
    movie.genres = json!(["Mystery"]);
    movie.chapters = json!([{"StartPositionTicks": 0, "ImageTag": "preview"}]);
    movie.width = Some(1920);
    movie.height = Some(1080);
    movie.run_time_ticks = Some(30_000_000);
    movie.media_sources = json!([{"Id":"alternate"}]);
    movie.media_streams = json!([{"Type":"Video"}]);
    movie.extra_data = json!({"LinlangEmbyImport":{"ItemId":"a", "ServerId":dir}});
    let first = items::insert(&pool, &movie).await?;
    let full = items::get_by_id_projected(&pool, first, Default::default())
        .await?
        .unwrap();
    let lite =
        items::get_by_id_projected(&pool, first, emby_db::repo::items::MediaItemFields::BASIC)
            .await?
            .unwrap();
    assert_eq!((full.id, lite.id), (first, first));
    assert_eq!(full.genres, movie.genres);
    assert_eq!(lite.genres, json!([]));
    assert_eq!(lite.media_streams, json!([]));
    assert_eq!(
        items::entity_id_for_version(&pool, first).await?,
        Some(full.entity_id)
    );
    assert_eq!(
        items::entity_ids_for_versions(&pool, &[first]).await?[&first],
        full.entity_id
    );
    assert_eq!(
        items::version_paths_by_ids(&pool, &[first, -1])
            .await?
            .into_keys()
            .collect::<Vec<_>>(),
        [first]
    );
    let (versions, requested) = items::playback_versions(&pool, full.clone()).await?;
    assert_eq!(versions[requested].id, first);
    assert_eq!(versions[requested].genres, movie.genres);
    assert_eq!(versions.iter().filter(|item| item.id == first).count(), 1);
    assert!(items::path_in_library_exists(&pool, library, &path).await?);
    assert!(!items::path_in_library_exists(&pool, library, "/absent").await?);
    assert_eq!(
        items::get_by_ids(&pool, &[first]).await?[0].presentation_id,
        full.presentation_id
    );
    assert_eq!(
        items::get_by_entity_media_source_id(
            &pool,
            full.entity_id,
            "alternate",
            items::MediaItemFields::PLAYBACK
        )
        .await?
        .unwrap()
        .id,
        first
    );
    assert_eq!(
        items::get_by_path_projected(&pool, None, &path, items::MediaItemFields::default())
            .await?
            .unwrap()
            .id,
        first
    );
    assert_eq!(
        items::get_by_path_projected(
            &pool,
            Some(library),
            &path,
            items::MediaItemFields::default()
        )
        .await?
        .unwrap()
        .id,
        first
    );
    assert!(
        items::get_by_path_projected(&pool, Some(-1), &path, items::MediaItemFields::default())
            .await?
            .is_none()
    );
    let paths = std::slice::from_ref(&path);
    let scanner = items::get_scanner_items_by_paths(&pool, library, paths).await?;
    assert_eq!(scanner.len(), 1);
    assert_eq!(scanner[0].r#type, "Movie");
    assert_eq!(scanner[0].media_streams, movie.media_streams);
    assert_eq!(scanner[0].extra_data, full.extra_data);
    assert_eq!(
        items::version_candidates_by_paths(&pool, paths).await?[&path][0].version_id,
        first
    );
    assert_eq!(
        items::version_candidates_by_emby_import(&pool, &dir, &["a".into()]).await?["a"][0]
            .entity_id,
        full.entity_id
    );
    assert_eq!(
        items::cover_candidates(&pool, &[first]).await?[0].entity_id,
        full.entity_id
    );
    let content_ids =
        async |ids: &[i64]| -> emby_db::DbResult<std::collections::HashMap<i64, i64>> {
            Ok(
                items::get_by_ids_projected(&pool, ids, items::MediaItemFields::BASIC)
                    .await?
                    .into_iter()
                    .map(|row| (row.id, row.content_id))
                    .collect(),
            )
        };
    assert!(content_ids(&[first]).await?[&first] > 0);

    let shared = insert_test_library(&pool, "Other mount", "movies").await;
    let mut copy = empty_media_insert("Shared file".into(), "Movie", shared);
    copy.path = Some(path.clone());
    let other = items::insert(&pool, &copy).await?;
    assert!(matches!(
        items::get_by_path_projected(&pool, None, &path, items::MediaItemFields::default()).await,
        Err(emby_db::DbError::Conflict(_))
    ));
    for (owner, version) in [(library, first), (shared, other)] {
        assert_eq!(
            items::get_by_path_projected(
                &pool,
                Some(owner),
                &path,
                items::MediaItemFields::default()
            )
            .await?
            .unwrap()
            .id,
            version
        );
    }
    emby_db::repo::libraries::delete(&pool, shared).await?;

    // A backdated insert must follow the first version in the preview sweep.
    movie.date_created -= chrono::Duration::days(1);
    movie.path = Some(format!("{dir}/two.mkv"));
    movie.name = "Second".into();
    movie.extra_data = json!({"ChaptersProbedEmpty": true});
    let second = items::insert(&pool, &movie).await?;
    let mut after_id = None;
    for expected in [first, second] {
        let page = items::list_library_video_items_after(
            &pool,
            library,
            &["Movie"],
            after_id,
            1,
            items::MediaItemFields {
                images: false,
                chapters: true,
                ..items::MediaItemFields::BASIC
            },
        )
        .await?;
        let physical =
            items::list_scoped_physical_paths_after(&pool, library, &[], after_id, 1).await?;
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].id, expected);
        assert_eq!(physical, [(expected, page[0].path.clone().unwrap())]);
        assert_eq!(page[0].chapters, movie.chapters);
        assert_eq!(page[0].media_streams, json!([]));
        assert_eq!(page[0].media_sources, json!([]));
        assert_eq!(page[0].genres, json!([]));
        assert_eq!(page[0].width, movie.width);
        assert_eq!(page[0].height, movie.height);
        assert_eq!(page[0].run_time_ticks, movie.run_time_ticks);
        if expected == first {
            assert_eq!(page[0].play_path(), full.play_path());
            assert_eq!(page[0].extra_data, full.extra_data);
        } else {
            assert_eq!(page[0].extra_data["ChaptersProbedEmpty"], true);
        }
        after_id = Some(expected);
    }
    let sweep: String = sqlx::query_scalar(
        r#"SELECT replace(statement, '"', '') FROM pg_prepared_statements
            WHERE replace(statement, '"', '') LIKE '%media_versions.chapters%media_versions.id > $2%'
              AND statement NOT LIKE '%pg_prepared_statements%'"#,
    )
    .fetch_one(&pool)
    .await?;
    assert!(sweep.contains("media_versions.library_id = $1"), "{sweep}");
    assert!(
        sweep.contains("ORDER BY media_versions.id ASC LIMIT"),
        "{sweep}"
    );
    assert!(!sweep.contains("media_versions.media_streams"), "{sweep}");
    assert_eq!(
        items::count_library_physical_versions(&pool, library).await?,
        2
    );
    assert_eq!(
        items::count_library_paths_under_prefix(&pool, library, &dir).await?,
        2
    );
    assert_eq!(
        items::list_scoped_physical_paths_after(&pool, library, &[dir.as_str()], None, 1)
            .await?
            .into_iter()
            .map(|(_, p)| p)
            .collect::<Vec<_>>(),
        [path]
    );
    let similar = items::get_similar_items_with_policy(
        &pool,
        first,
        "Movie",
        &[library],
        VisibilityPolicy::default(),
        5,
        items::MediaItemFields::BASIC,
    )
    .await?;
    assert_eq!(similar.len(), 1);
    assert_eq!(similar[0].id, second);
    assert_genres_plan(&pool, library).await?;
    // The source and its best match both appear in a second library.
    let other_library = insert_test_library(&pool, "Copies", "movies").await;
    for (source, rating) in [(first, 10.0), (second, 9.0)] {
        let mut duplicate = empty_media_insert("Copy".into(), "Movie", other_library);
        duplicate.path = Some(format!("/copy/{source}.mkv"));
        duplicate.genres = json!(["Mystery"]);
        duplicate.community_rating = Some(rating);
        let copy_id = items::insert(&pool, &duplicate).await?;
        sqlx::query(
            "UPDATE media_entities SET content_id = $1
                     WHERE id = (SELECT entity_id FROM media_versions WHERE id = $2)",
        )
        .bind(content_ids(&[source]).await?[&source])
        .bind(copy_id)
        .execute(&pool)
        .await?;
    }
    let copies = items::get_similar_items_with_policy(
        &pool,
        first,
        "Movie",
        &[library, other_library],
        VisibilityPolicy::default(),
        5,
        Default::default(),
    )
    .await?;
    assert_eq!(copies.len(), 1);
    assert_eq!(copies[0].content_id, similar[0].content_id);
    assert_eq!(copies[0].library_id, other_library);
    emby_db::repo::libraries::delete(&pool, other_library).await?;

    let Show {
        series,
        season,
        episodes,
        path,
        name,
        tmdb,
    } = insert_show(&pool, library).await?;
    let providers = [("Tmdb".to_owned(), tmdb.clone())];
    let key = ("Series".to_owned(), "tmdb".to_owned(), tmdb.clone());
    let matches = items::entity_candidates_by_providers(&pool, std::slice::from_ref(&key)).await?;
    assert_eq!(matches[&key][0].version_id, series);
    assert_eq!(
        items::get_provider_ids_for_version(&pool, series).await?,
        Some(json!({"Tmdb":tmdb}))
    );
    let metadata = items::playback_history_item_meta_by_versions(&pool, &episodes).await?;
    assert_eq!(
        metadata[&episodes[1]].series_name.as_deref(),
        Some(name.as_str())
    );
    assert_eq!(
        items::find_synthetic_series_by_path(&pool, library, &path)
            .await?
            .unwrap()
            .id,
        series
    );
    assert_eq!(
        items::find_synthetic_series_by_provider_ids(&pool, library, &providers)
            .await?
            .unwrap()
            .id,
        series
    );
    assert_eq!(
        items::find_synthetic_series_by_name_and_year(
            &pool,
            library,
            &name,
            Some(2024),
            &providers
        )
        .await?
        .unwrap()
        .id,
        series
    );
    assert!(
        items::find_synthetic_series_by_name_and_year(
            &pool,
            library,
            &name,
            None,
            &[("Tmdb".into(), "wrong".into())]
        )
        .await?
        .is_none()
    );
    assert_eq!(
        items::find_canonical_entity_row_by_provider(&pool, library, "Series", " TMDB ", &tmdb)
            .await?
            .unwrap()
            .id,
        series
    );
    assert_eq!(
        items::find_synthetic_season_by_number(&pool, library, series, Some(1))
            .await?
            .unwrap()
            .id,
        season
    );
    assert_eq!(
        items::find_scraped_episode_by_hierarchy(
            &pool,
            library,
            series,
            1,
            items::EpisodeSpan::new(1, None),
        )
        .await?
        .unwrap()
        .id,
        episodes[0]
    );
    assert_eq!(
        items::MigrationSeasonTarget::find_for_import(
            &pool,
            library,
            series,
            "server",
            None,
            Some(1)
        )
        .await?
        .unwrap()
        .id,
        season
    );
    let children = items::tv_child_candidates_by_series_providers(
        &pool,
        &[
            (
                "tmdb".into(),
                tmdb.clone(),
                "Season".into(),
                None,
                Some(1),
                None,
            ),
            (
                "tmdb".into(),
                tmdb.clone(),
                "Episode".into(),
                Some(1),
                Some(2),
                None,
            ),
        ],
    )
    .await?;
    assert_eq!(
        children.iter().map(|c| c.version_id).collect::<Vec<_>>(),
        [season, episodes[1]]
    );
    let targets = items::playlist_targets(&pool, &[series, season, first]).await?;
    assert_eq!(targets[&series].item_ids, episodes);
    assert_eq!(targets[&season].item_ids, episodes);
    assert_eq!(targets[&first].item_ids, [first]);
    let policy_targets = items::playlist_targets_with_policy(
        &pool,
        &[series, season],
        &[library],
        VisibilityPolicy::default(),
    )
    .await?;
    assert_eq!(policy_targets[&series].item_ids, episodes);
    assert_eq!(policy_targets[&season].item_ids, episodes);
    for (folder, kind) in [(series, "Series"), (season, "Season")] {
        let episode = items::first_episode(&pool, folder, kind).await?.unwrap();
        assert_eq!(episode.id, targets[&folder].item_ids[0]);
        assert_eq!(episode.path, Some(format!("{path}/S01E01.mkv")));
    }
    assert!(
        items::first_episode(&pool, series, "Season")
            .await?
            .is_none()
    );
    let first_sql: String = sqlx::query_scalar(
        "SELECT statement FROM pg_prepared_statements
         WHERE statement LIKE '%SELECT primary_version_id FROM logical_episodes%'
           AND statement NOT LIKE '%pg_prepared_statements%'",
    )
    .fetch_one(&pool)
    .await?;
    assert!(first_sql.contains("LIMIT 1)"), "{first_sql}");
    assert!(!first_sql.contains("ARRAY_AGG"), "{first_sql}");
    let tree = items::get_item_tree_ids(&pool, series, VisibilityPolicy::default()).await?;
    let mut versions = vec![series, season];
    versions.extend_from_slice(&episodes);
    versions.sort_unstable();
    let keys = content_ids(&versions).await?;
    assert_eq!(
        tree,
        versions
            .iter()
            .map(|&id| (id, keys[&id]))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        items::version_paths_by_ids(&pool, &versions)
            .await?
            .into_values()
            .flatten()
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        4
    );
    assert_eq!(
        items::get_recursive_refresh_version_ids(&pool, series, "Series").await?[0].0,
        series
    );
    assert_eq!(
        items::list_marker_series(&pool, &[library], None).await?[0].id,
        series
    );
    for scope in [vec![], vec![episodes[0]], vec![series, episodes[0]]] {
        let expected = if scope.contains(&series) {
            vec![series]
        } else {
            vec![]
        };
        let scope = scope.into_iter().collect();
        let scoped = items::list_marker_series(&pool, &[library], Some(&scope)).await?;
        assert_eq!(
            scoped.into_iter().map(|s| s.id).collect::<Vec<_>>(),
            expected
        );
    }
    assert_eq!(
        items::list_marker_episodes(&pool, series).await?[1].id,
        episodes[1]
    );
    let newest = items::list_recent_episodes_for_catch_up_page(&pool, library, 7, None, 1).await?;
    let cursor = Some((newest[0].date_created, newest[0].id));
    let older = items::list_recent_episodes_for_catch_up_page(&pool, library, 7, cursor, 5).await?;
    assert_eq!(older.len(), 2);
    assert!(older.iter().all(|row| row.id != newest[0].id));
    sqlx::query(
        "UPDATE media_versions SET intro_start_ticks = 2, intro_end_ticks = 20 WHERE id = $1",
    )
    .bind(episodes[0])
    .execute(&pool)
    .await?;
    assert!(items::list_episode_intros(&pool).await?.contains(&(
        episodes[0],
        format!("{path}/S01E01.mkv"),
        2,
        20
    )));

    sqlx::query(
        "UPDATE media_entities SET browse_parent_id = (SELECT entity_id FROM media_versions WHERE id=$1), is_locked = TRUE WHERE primary_version_id = $2",
    )
    .bind(season)
    .bind(series)
    .execute(&pool)
    .await?;
    assert!(
        items::get_by_id_projected(&pool, series, items::MediaItemFields::BASIC)
            .await?
            .is_some_and(|row| row.is_locked())
    );
    let locked = items::locked_hierarchy_targets(&pool, &[series, season]).await?;
    assert_eq!(locked.len(), 1);
    assert_eq!(locked[&series], matches[&key][0].entity_id);
    let chain = items::get_ancestors_projected(
        &pool,
        episodes[0],
        items::MediaItemFields {
            images: false,
            provider_ids: true,
            ..items::MediaItemFields::BASIC
        },
    )
    .await?;
    assert_eq!(
        chain.iter().map(|row| row.id).collect::<Vec<_>>(),
        [season, series]
    );
    assert_eq!(chain[1].provider_ids["Tmdb"], tmdb);
    let sql: String = sqlx::query_scalar(
        "SELECT statement FROM pg_prepared_statements WHERE statement LIKE 'WITH RECURSIVE ancestors%'",
    )
    .fetch_one(&pool)
    .await?;
    assert!(sql.contains("provider_ids"));
    for column in [
        "people",
        "media_streams",
        "media_sources",
        "chapters",
        "image_tags",
    ] {
        assert!(!sql.contains(column), "{column} should not be projected");
    }
    let chain =
        items::get_ancestors_projected(&pool, series, items::MediaItemFields::default()).await?;
    assert_eq!(chain.iter().map(|row| row.id).collect::<Vec<_>>(), [season]);
    Ok(())
}

async fn assert_genres_plan(pool: &PgPool, library: i64) -> Result<()> {
    let sql: String = sqlx::query_scalar(
        "SELECT statement FROM pg_prepared_statements WHERE statement LIKE '%ranked_entities%'
         AND statement NOT LIKE '%pg_prepared_statements%'",
    )
    .fetch_one(pool)
    .await?;
    let mut tx = pool.begin().await?;
    // Give the planner a realistic population of nonmatching rows even on an empty test DB.
    sqlx::query(
        "WITH content AS (
           INSERT INTO content_identities (type) SELECT 'Movie' FROM generate_series(1,3000) RETURNING id
         )
         INSERT INTO media_entities (library_id, type, name, content_id)
         SELECT $1, 'Movie', 'Other ' || id, id FROM content",
    )
    .bind(library)
    .execute(&mut *tx)
    .await?;
    sqlx::raw_sql("ANALYZE media_entities; SET LOCAL plan_cache_mode = force_generic_plan")
        .execute(&mut *tx)
        .await?;
    let explain = format!("EXPLAIN (GENERIC_PLAN, COSTS OFF) {sql}");
    let plan_text = |rows: Vec<sqlx::postgres::PgRow>| {
        rows.iter()
            .map(|row| row.get::<&str, _>(0))
            .collect::<Vec<_>>()
            .join("\n")
    };
    let sparse = plan_text(
        sqlx::raw_sql(sqlx::AssertSqlSafe(explain.clone()))
            .fetch_all(&mut *tx)
            .await?,
    );
    assert!(
        sparse.contains("media_entities_facets_idx")
            || sparse.contains("media_entities_genres_idx"),
        "{sparse}"
    );
    // With metadata on every movie the sparse library key cannot separate
    // matching genres. The GIN predicate must still be usable by generic plans.
    sqlx::query(
        r#"WITH added AS (
            UPDATE media_entities SET genres = '["Other"]' WHERE library_id=$1 AND name LIKE 'Other %'
            RETURNING id, library_id
        ), presentations AS (
            INSERT INTO media_presentations(entity_id, library_id)
            SELECT id, library_id FROM added RETURNING id, entity_id, library_id
        )
        INSERT INTO media_versions(entity_id, presentation_id, library_id, path)
        SELECT entity_id, id, library_id, '/tmp/similar/' || id || '.mkv' FROM presentations"#,
    ).bind(library).execute(&mut *tx).await?;
    sqlx::raw_sql("ANALYZE media_entities, media_versions")
        .execute(&mut *tx)
        .await?;
    let plan = plan_text(
        sqlx::raw_sql(sqlx::AssertSqlSafe(explain))
            .fetch_all(&mut *tx)
            .await?,
    );
    tx.rollback().await?;
    assert!(plan.contains("media_entities_genres_idx"), "{plan}");
    Ok(())
}

async fn assert_visible_series_rules(pool: &PgPool, library: i64, tags: &[String]) -> Result<()> {
    use items::{ItemQuery, VirtualLibraryQuery};

    // Only episode 3 is 4K HDR. Including it raises the mean from 150 to 200.
    for rule in [
        VirtualLibraryQuery {
            min_video_width: Some(3840),
            ..Default::default()
        },
        VirtualLibraryQuery {
            hdr_mode: Some("hdr".into()),
            ..Default::default()
        },
        VirtualLibraryQuery {
            min_runtime_ticks: Some(200),
            max_runtime_ticks: Some(200),
            ..Default::default()
        },
    ] {
        let query = ItemQuery {
            library_id: Some(library),
            item_type: Some("Series".into()),
            virtual_rule: Some(rule),
            ..Default::default()
        };
        assert_eq!(
            items::query_ordered_version_ids(pool, &query).await?.len(),
            2
        );
        for restricted in [
            ItemQuery {
                policy_blocked_tags: Some(tags.to_vec()),
                ..query.clone()
            },
            ItemQuery {
                parental_rating_limit: Some(5),
                ..query
            },
        ] {
            assert!(
                items::query_ordered_version_ids(pool, &restricted)
                    .await?
                    .is_empty()
            );
            assert_eq!(items::query_items(pool, &restricted).await?.total_count, 0);
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn hierarchy_tv_folder_counts_policy_isolation_and_next_up_lite_projection() -> Result<()> {
    let pool = test_pool_with_size(1).await;
    let library = insert_test_library(&pool, "TV counts", "tvshows").await;
    let user = users::insert(
        &pool,
        &Uuid::new_v4().to_string(),
        "",
        &json!({}),
        &json!({}),
    )
    .await?;
    let a = insert_show(&pool, library).await?;
    let b = insert_show(&pool, library).await?;
    let series = [a.series, b.series];
    let seasons = [a.season, b.season];
    let watched_at = Utc::now();
    playstate::mark_played(&pool, user, a.episodes[0], watched_at).await?;
    let tags = [" BLOCKEDTAGS ".to_owned()];
    assert_visible_series_rules(&pool, library, &tags).await?;
    let policy = VisibilityPolicy {
        blocked_tags: Some(&tags),
        ..Default::default()
    };
    let counts = items::get_tv_folder_counts(&pool, &series, &seasons, user, policy).await?;
    let all =
        items::get_tv_folder_counts(&pool, &series, &seasons, user, VisibilityPolicy::default())
            .await?;
    let paths = items::get_tv_folder_child_paths(&pool, &series, &seasons, policy).await?;
    let runtimes = items::get_tv_folder_avg_runtimes(&pool, &series, &seasons, policy).await?;
    let people = items::get_series_child_people(&pool, &series, policy).await?;

    // With the same tags in inclusive mode only episode 3 is visible. Neither
    // the first file nor the guest from episode 2 may supply folder metadata.
    let inclusive = VisibilityPolicy {
        tag_blocking_mode_inclusive: true,
        ..policy
    };
    let selected = items::get_tv_folder_child_paths(&pool, &series, &seasons, inclusive).await?;
    let selected_ticks =
        items::get_tv_folder_avg_runtimes(&pool, &series, &seasons, inclusive).await?;
    assert!(
        items::get_series_child_people(&pool, &series, inclusive)
            .await?
            .is_empty()
    );
    let hidden = VisibilityPolicy {
        parental_rating_limit: Some(-1),
        ..Default::default()
    };
    let empty_paths = items::get_tv_folder_child_paths(&pool, &series, &seasons, hidden).await?;
    let empty_ticks = items::get_tv_folder_avg_runtimes(&pool, &series, &seasons, hidden).await?;
    assert!(
        items::get_series_child_people(&pool, &series, hidden)
            .await?
            .is_empty()
    );
    for (show, unplayed) in [(&a, 1), (&b, 2)] {
        let parent = counts[&show.series];
        let child = counts[&show.season];
        assert_eq!(
            (parent.series_season_count, parent.series_episode_count),
            (1, 2)
        );
        assert_eq!((child.child_count, child.recursive_item_count), (2, 2));
        for id in [show.series, show.season] {
            assert_eq!(counts[&id].unplayed_item_count, unplayed);
            assert_eq!(all[&id].unplayed_item_count, unplayed + 1);
            assert_eq!(paths[&id], Some(format!("{}/S01E01.mkv", show.path)));
            assert_eq!(runtimes[&id], Some(150));
            assert_eq!(selected[&id], Some(format!("{}/S01E03.mkv", show.path)));
            assert_eq!(selected_ticks[&id], Some(300));
            assert_eq!(empty_paths[&id], None);
            assert_eq!(empty_ticks[&id], None);
        }
        assert!(people.iter().any(|(id, cast)| *id == show.series
            && cast[0]["Name"] == "Guest"
            && cast[0]["Type"] == "Actor"
            && cast[0]["PublicId"].is_string()));
    }
    sqlx::query(
        "INSERT INTO images (entity_id, image_type, image_index, path, tag)
        SELECT entity_id, 'Backdrop', n, 'image-' || n, 'tag-' || n
        FROM media_versions CROSS JOIN (VALUES (2), (1)) AS slots(n) WHERE id = $1",
    )
    .bind(a.series)
    .execute(&pool)
    .await?;
    assert_eq!(
        items::get_series_backdrop_tags(&pool, &series).await?[&a.series],
        ["tag-1", "tag-2"]
    );

    sqlx::query(
        "UPDATE media_entities SET tags = '[\"BlockedTags\"]' WHERE primary_version_id = $1",
    )
    .bind(b.series)
    .execute(&pool)
    .await?;
    assert_eq!(
        items::get_library_root_entity_counts(&pool, &[library], policy).await?[&library],
        (0, 1, 1)
    );
    assert_eq!(
        items::get_library_root_entity_counts(&pool, &[library], VisibilityPolicy::default())
            .await?[&library],
        (0, 2, 2)
    );

    // The same one-connection pool captures both SQL paths. A zero-size page
    // needs the count statement only, without preparing a payload query.
    let tag_policy = VisibilityPolicy {
        blocked_tags: Some(&tags),
        ..Default::default()
    };
    let single = items::get_next_up_for_series_with_policy(
        &pool,
        user,
        a.series,
        &[library],
        tag_policy,
        0,
        0,
        true,
        Default::default(),
    )
    .await?;
    let global = items::get_next_up_global_with_policy(
        &pool,
        user,
        &[library],
        None,
        tag_policy,
        0,
        0,
        true,
        Default::default(),
    )
    .await?;
    for (page, total) in [single, global] {
        assert!(page.is_empty());
        assert_eq!(total, 1);
    }
    let payloads: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pg_prepared_statements WHERE statement LIKE '%latest_watched%'
         AND statement LIKE '%__total_count%' AND statement NOT LIKE '%pg_prepared_statements%'",
    )
    .fetch_one(&pool)
    .await?;
    assert_eq!(payloads, 0);

    for lite in [true, false] {
        for (include_total, start) in [(true, 0), (false, 0), (true, 10)] {
            let fields = if lite {
                items::MediaItemFields::BASIC
            } else {
                Default::default()
            };
            let single = items::get_next_up_for_series_with_policy(
                &pool,
                user,
                a.series,
                &[library],
                tag_policy,
                start,
                10,
                include_total,
                fields,
            )
            .await?;
            let global = items::get_next_up_global_with_policy(
                &pool,
                user,
                &[library],
                Some(&series),
                tag_policy,
                start,
                10,
                include_total,
                fields,
            )
            .await?;
            for (page, count) in [single, global] {
                assert_eq!(count, i32::from(include_total));
                if start > 0 {
                    assert!(page.is_empty());
                } else {
                    assert_eq!(page.len(), 1);
                    assert_eq!(page[0].id, a.episodes[1]);
                    assert_eq!(page[0].name, "S01E02");
                    assert_eq!(page[0].people.as_array().unwrap().len(), usize::from(!lite));
                }
            }
        }
        if lite {
            assert_lite_next_up_sql(&pool).await?;
            // Keep the watched episode under its season, but attach the next
            // one directly to the series for the full-projection iteration.
            let moved = sqlx::query(
                "UPDATE media_entities SET tv_parent_type = 'Series',
                 tv_parent_id = (SELECT entity_id FROM media_versions WHERE id = $1),
                 browse_parent_id = (SELECT entity_id FROM media_versions WHERE id = $3),
                 observed_season_number = 1 WHERE primary_version_id = $2",
            )
            .bind(a.series)
            .bind(a.episodes[1])
            .bind(a.season)
            .execute(&pool)
            .await?;
            assert_eq!(moved.rows_affected(), 1);
            // The new membership must be visible immediately to every reader.
            let changed =
                items::get_tv_folder_counts(&pool, &series, &seasons, user, policy).await?;
            assert_eq!(changed[&a.series].series_episode_count, 2);
            assert_eq!(changed[&a.season].child_count, 1);
            assert_eq!(changed[&a.season].unplayed_item_count, 0);
            assert!(
                !items::get_item_tree_ids(&pool, a.season, policy)
                    .await?
                    .iter()
                    .any(|(version, _)| *version == a.episodes[1])
            );
            let playlist = items::playlist_targets(&pool, &[a.series, a.season]).await?;
            assert_eq!(playlist[&a.series].item_ids, a.episodes);
            assert_eq!(playlist[&a.season].item_ids, [a.episodes[0], a.episodes[2]]);
            let visible = items::get_tv_folder_counts(
                &pool,
                &[a.series],
                &[a.season],
                user,
                VisibilityPolicy::default(),
            )
            .await?;
            assert_eq!(visible[&a.season].child_count, 2);
            assert_eq!(visible[&a.series].series_episode_count, 3);
        }
    }
    // After the viewer's rating limit changes, the newer R-rated episode
    // must not move the cursor past the still-visible second episode.
    playstate::mark_played(
        &pool,
        user,
        a.episodes[2],
        watched_at + chrono::Duration::hours(1),
    )
    .await?;
    for (rating, expected) in [(None, None), (Some(5), Some(a.episodes[1]))] {
        let rating_policy = VisibilityPolicy {
            parental_rating_limit: rating,
            ..Default::default()
        };
        let single = items::get_next_up_for_series_with_policy(
            &pool,
            user,
            a.series,
            &[library],
            rating_policy,
            0,
            10,
            true,
            Default::default(),
        )
        .await?;
        let global = items::get_next_up_global_with_policy(
            &pool,
            user,
            &[library],
            None,
            rating_policy,
            0,
            10,
            true,
            Default::default(),
        )
        .await?;
        for (page, total) in [single, global] {
            assert_eq!(page.first().map(|row| row.id), expected);
            assert_eq!(total, i32::from(expected.is_some()));
        }
    }
    // A rescan of the same episode coordinates must not undo a custom
    // browse location, reset the provider identity or expand the other season.
    let ep = b.episodes[0];
    let before = items::get_by_id(&pool, ep).await?.unwrap();
    sqlx::query("UPDATE media_entities SET browse_parent_id=(SELECT entity_id FROM media_versions WHERE id=$1) WHERE primary_version_id=$2")
        .bind(a.season).bind(ep).execute(&pool).await?;
    let mut scanned_ep =
        items::get_scanner_items_by_paths(&pool, library, &[before.path.clone().unwrap()])
            .await?
            .pop()
            .unwrap();
    let outcome = scanned_ep
        .apply_scan(
            &pool,
            items::ScanUpdate {
                episode: Some(items::ScannedEpisode {
                    series_id: b.series,
                    season_id: b.season,
                    index_number: Some(1),
                    index_number_end: None,
                    parent_index_number: Some(1),
                    managed_extra_patch: json!({}),
                }),
                ..Default::default()
            },
        )
        .await?
        .unwrap()
        .episode;
    assert_eq!(outcome, items::EpisodeStructureUpdate::Unchanged);
    let after = items::get_by_id(&pool, ep).await?.unwrap();
    assert_eq!(after.provider_ids, before.provider_ids);
    assert_eq!(after.parent_id, Some(a.season));
    assert_eq!(after.season_id, Some(b.season));
    assert!(
        !items::removal_candidates(&pool, library, a.season)
            .await?
            .iter()
            .any(|(id, _)| *id == ep)
    );
    assert!(
        !items::get_recursive_refresh_version_ids(&pool, a.season, "Season")
            .await?
            .iter()
            .any(|(id, _)| *id == ep)
    );
    let members = items::removal_candidates(&pool, library, b.season).await?;
    assert!(members.iter().any(|(id, _)| *id == ep));
    assert!(!items::removal_is_visible(&pool, library, &members, policy).await?);
    let pinned = emby_db::repo::libraries::get_by_id(&pool, library)
        .await?
        .unwrap();
    let root = items::get_by_id(&pool, b.season).await?.unwrap();
    let scope = items::RemovalScope::Tree {
        root: root.id,
        entity_id: root.entity_id,
    };
    assert!(matches!(
        items::stage_planned_versions(&pool, &pinned, &members, scope, policy).await,
        Err(emby_db::DbError::Conflict(_))
    ));
    assert!(items::get_by_id(&pool, b.episodes[2]).await?.is_some());

    // Metadata and credits can survive the final version, but cannot
    // contribute an episode to a user's folder.
    playstate::mark_played(&pool, user, b.episodes[0], watched_at).await?;
    sqlx::query("DELETE FROM media_versions WHERE id = $1")
        .bind(b.episodes[1])
        .execute(&pool)
        .await?;
    let counts = items::get_tv_folder_counts(&pool, &series, &seasons, user, policy).await?;
    assert_eq!(counts[&b.series].series_episode_count, 1);
    assert_eq!(counts[&b.season].child_count, 1);
    assert_eq!(counts[&b.series].unplayed_item_count, 0);
    assert!(
        items::get_series_child_people(&pool, &[b.series], policy)
            .await?
            .is_empty()
    );
    let played = items::query_ordered_version_ids(
        &pool,
        &items::ItemQuery {
            user_id: Some(user),
            ids: Some(vec![a.season, b.series, b.season]),
            is_played: Some(true),
            policy_blocked_tags: Some(tags.to_vec()),
            ..Default::default()
        },
    )
    .await?;
    // Show B itself is tag-blocked (set above for library counts).
    // Its visible season remains eligible, just like season A.
    assert_eq!(played.len(), 2, "{played:?}");
    assert!(played.contains(&a.season) && played.contains(&b.season));
    assert!(!played.contains(&b.series));
    // Bulk access needs only version IDs. Episodes inherit their TV series
    // rating even when a separate browse parent has been assigned.
    sqlx::query("UPDATE media_entities SET official_rating = 'R' WHERE primary_version_id = $1")
        .bind(b.series)
        .execute(&pool)
        .await?;
    let ids = [a.season, b.season, ep, a.episodes[2], a.season, -1];
    let plain = items::visible_version_ids(&pool, &ids, &[library], Default::default()).await?;
    assert_eq!(plain.len(), 4);
    assert!(
        items::visible_version_ids(&pool, &ids, &[-1], Default::default())
            .await?
            .is_empty()
    );
    let limited = VisibilityPolicy {
        parental_rating_limit: Some(5),
        ..policy
    };
    let visible = items::visible_version_ids(&pool, &ids, &[library], limited).await?;
    assert_eq!(visible, std::collections::HashSet::from([a.season]));
    let rows =
        items::get_visible_by_ids_projected(&pool, &ids, Default::default(), limited).await?;
    assert_eq!(
        rows.into_iter().map(|row| row.id).collect::<Vec<_>>(),
        [a.season]
    );
    Ok(())
}

async fn assert_lite_next_up_sql(pool: &PgPool) -> Result<()> {
    let statements: Vec<String> = sqlx::query_scalar(
        "SELECT statement FROM pg_prepared_statements WHERE statement LIKE '%latest_watched%'
         AND statement LIKE '%__total_count%' AND statement NOT LIKE '%pg_prepared_statements%'",
    )
    .fetch_all(pool)
    .await?;
    assert_eq!(statements.len(), 4);
    let mut global_plans = 0;
    for statement in statements {
        if statement.contains("paged_candidates") {
            let plan = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                "EXPLAIN (GENERIC_PLAN, COSTS OFF) {statement}"
            )))
            .fetch_all(pool)
            .await?;
            assert!(
                plan.iter()
                    .any(|row| row.get::<&str, _>(0).contains("CTE Scan on matched_series"))
            );
            global_plans += 1;
        }
        // Policy predicates still need tags. Inspect only the outer SELECT list.
        let sql = statement.replace('"', "");
        let projection = sql
            .split_once("__total_count,")
            .unwrap()
            .1
            .split_once("FROM ")
            .unwrap()
            .0;
        assert!(projection.contains("version.id") && projection.contains("media_items.name"));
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
            assert!(!projection.contains(&format!(".{column}")), "{projection}");
        }
    }
    assert_eq!(global_plans, 2);
    Ok(())
}
