//! Catalog reads across representative versions, user state, paging, and search.
use crate::common::{empty_media_insert, insert_test_library, test_pool_with_size, unique_tmdb_id};
use anyhow::Result;
use emby_db::repo::{
    items::{self, ItemQuery, UserTasteProfile, VirtualLibraryQuery},
    playstate, users,
};
use serde_json::json;
use sqlx::PgPool;

async fn assert_projections(pool: &PgPool, q: &ItemQuery, expected: &[i64]) -> Result<()> {
    let page = items::query_items(pool, q).await?;
    assert_eq!(page.total_count, expected.len() as i64);
    assert_eq!(
        page.items.iter().map(|row| row.id).collect::<Vec<_>>(),
        expected
    );
    assert_eq!(items::query_ordered_version_ids(pool, q).await?, expected);
    let count = items::query_items(
        pool,
        &ItemQuery {
            limit: Some(0),
            ..q.clone()
        },
    )
    .await?;
    assert!(count.items.is_empty());
    assert_eq!(count.total_count, page.total_count);
    assert_eq!(
        items::query_matching_targets(pool, q).await?,
        page.items
            .iter()
            .map(|row| (row.entity_id, row.id))
            .collect::<Vec<_>>()
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn query_items_multi_version_user_state_collapse_virtual_pool_and_targets_parity()
-> Result<()> {
    let pool = test_pool_with_size(1).await;
    let library = insert_test_library(&pool, "Versions", "movies").await;
    let user = users::insert(
        &pool,
        &format!("viewer-{library}"),
        "",
        &json!({}),
        &json!({}),
    )
    .await?;
    let mut movie = empty_media_insert("Watched".into(), "Movie", library);
    movie.path = Some(format!("/media/{library}/a.mkv"));
    movie.run_time_ticks = Some(30_000_000_000);
    let a = items::insert(&pool, &movie).await?;
    movie.path = Some(format!("/media/{library}/b.mkv"));
    let b = items::insert(&pool, &movie).await?;
    items::merge_versions_into_primary(&pool, a, &[b]).await?;
    let entities = items::entity_ids_for_versions(&pool, &[a, b]).await?;
    assert_eq!(entities[&a], entities[&b]);
    let keys = items::user_data_keys_for_versions(&pool, &[a, b]).await?;
    assert_eq!(keys[&a], keys[&b]);
    let mut other = empty_media_insert("Fresh".into(), "Movie", library);
    other.path = Some(format!("/media/{library}/fresh.mkv"));
    other.genres = json!(["Drama"]);
    let fresh = items::insert(&pool, &other).await?;
    playstate::mark_played(&pool, user, a, chrono::Utc::now()).await?;
    playstate::set_favorite(&pool, user, a, true).await?;
    let base = ItemQuery {
        user_id: Some(user),
        library_id: Some(library),
        item_type: Some("Movie".into()),
        sort_by: Some("Name".into()),
        collapse_media_versions: true,
        ..Default::default()
    };
    let rule = VirtualLibraryQuery {
        pinned_item_ids: vec![b],
        deterministic_random_seed: Some("pool".into()),
        taste_profile: Some(UserTasteProfile {
            seed_count: 1,
            top_genres: vec![("drama".into(), 5.0)],
            ..Default::default()
        }),
        max_pool_items: Some(1),
        ..Default::default()
    };
    for virtual_rule in [None, Some(rule)] {
        let q = ItemQuery {
            virtual_rule,
            ..base.clone()
        };
        let expected = if q.virtual_rule.is_some() {
            &[b][..]
        } else {
            &[fresh, a][..]
        };
        assert_projections(&pool, &q, expected).await?;
        let search = ItemQuery {
            name_contains: Some("watched".into()),
            enable_chinese_search: true,
            lite_projection: true,
            limit: Some(1),
            ..q.clone()
        };
        let selected = if q.virtual_rule.is_some() { b } else { a };
        assert_projections(&pool, &search, &[selected]).await?;
        for (is_played, is_favorite) in [(Some(false), None), (None, Some(false))] {
            assert_projections(
                &pool,
                &ItemQuery {
                    is_played,
                    is_favorite,
                    ..q.clone()
                },
                &[fresh],
            )
            .await?;
        }
    }
    let uncollapsed = ItemQuery {
        collapse_media_versions: false,
        name_contains: Some("Watched".into()),
        limit: Some(1),
        start_index: 1,
        ..base
    };
    let page = items::query_items(&pool, &uncollapsed).await?;
    assert_eq!(page.total_count, 2);
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].id, b);
    assert_eq!(
        items::query_ordered_version_ids(&pool, &uncollapsed).await?,
        vec![b]
    );
    Ok(())
}

async fn assert_episodes(pool: &PgPool, q: &ItemQuery, ids: &[i64], total: i64) -> Result<()> {
    assert!(items::can_use_episode_browse_fast_path(q));
    let full = items::query_items(pool, q).await?;
    let lite = items::query_episodes_lite(pool, q).await?;
    assert_eq!((full.total_count, lite.total_count), (total, total));
    assert_eq!(lite.items.iter().map(|row| row.id).collect::<Vec<_>>(), ids);
    assert_eq!(full.items.len(), lite.items.len());
    for (row, original) in lite.items.iter().zip(full.items) {
        for field in [
            &row.media_sources,
            &row.media_streams,
            &row.people,
            &row.genres,
            &row.studios,
            &row.tags,
            &row.chapters,
            &row.external_urls,
            &row.remote_trailers,
            &row.locked_fields,
        ] {
            assert_eq!(field, &json!([]));
        }
        assert_eq!(row.id, original.id);
        assert_eq!(row.entity_id, original.entity_id);
        assert_eq!(row.presentation_id, original.presentation_id);
        assert_eq!(row.parent_id, original.parent_id);
        assert_eq!(row.series_id, original.series_id);
        assert_eq!(row.season_id, original.season_id);
        assert_eq!(row.path, original.path);
        assert_eq!(row.date_created, original.date_created);
        assert_eq!(row.official_rating, original.official_rating);
        assert_eq!(row.name, original.name);
        assert_eq!(row.index_number, original.index_number);
        assert_eq!(row.overview, original.overview);
        assert_eq!(row.run_time_ticks, original.run_time_ticks);
        assert_eq!(row.media_source_run_time_ticks, Some(43_000_000));
        assert_eq!(
            row.media_source_run_time_ticks,
            original.media_source_run_time_ticks
        );
        assert_eq!(row.provider_ids, original.provider_ids);
        assert_eq!(row.image_tags, original.image_tags);
        assert_eq!(row.backdrop_image_tags, original.backdrop_image_tags);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn query_episodes_lite_fast_path_and_cjk_vs_ascii_search_window_count() -> Result<()> {
    let pool = test_pool_with_size(1).await;
    let library = insert_test_library(&pool, "Episodes", "tvshows").await;
    let mut series = empty_media_insert("Show".into(), "Series", library);
    series.is_synthetic = true;
    series.is_folder = true;
    let show = items::insert(&pool, &series).await?;
    let mut season = empty_media_insert("Season 1".into(), "Season", library);
    season.series_id = Some(show);
    season.parent_id = Some(show);
    season.is_synthetic = true;
    season.is_folder = true;
    season.index_number = Some(1);
    let season = items::insert(&pool, &season).await?;
    let mut ids = Vec::new();
    for i in 1..=4 {
        let mut ep = empty_media_insert(format!("Episode {i}"), "Episode", library);
        ep.path = Some(format!("/media/{library}/ep{i}.mkv"));
        ep.series_id = Some(show);
        ep.season_id = Some(season);
        ep.parent_id = Some(season);
        ep.parent_index_number = Some(1);
        ep.index_number = Some(i);
        ep.overview = Some(format!("Part {i}"));
        ep.provider_ids = json!({"Tmdb": unique_tmdb_id().to_string()});
        ep.image_tags = json!({"Primary": "cover"});
        ep.backdrop_image_tags = json!(["wide"]);
        ep.run_time_ticks = Some(42_000_000);
        ep.media_sources = json!([{"RunTimeTicks": 43_000_000}]);
        ep.media_streams = json!([{"Type": "Video"}]);
        ep.people = json!([{"Name": "Actor", "Type": "Actor"}]);
        ep.genres = json!(["Drama"]);
        ep.studios = json!([{"Name":"Studio"}]);
        ep.tags = if i == 1 {
            json!(["hidden"])
        } else {
            json!(["Family"])
        };
        ep.official_rating = Some(if i == 4 { "R" } else { "G" }.into());
        ep.chapters = json!([{"Name":"Intro"}]);
        ep.external_urls = json!([{"Name":"Info"}]);
        ep.remote_trailers = json!([{"Name":"Preview"}]);
        ep.locked_fields = json!(["Name"]);
        ids.push(items::insert(&pool, &ep).await?);
    }
    let q = ItemQuery {
        library_ids: Some(vec![library]),
        series_id: Some(show),
        item_type: Some("Episode".into()),
        sort_by: Some("IndexNumber".into()),
        collapse_media_versions: true,
        ..Default::default()
    };
    assert_episodes(&pool, &q, &ids, 4).await?;
    assert_episodes(
        &pool,
        &ItemQuery {
            start_index: 1,
            limit: Some(2),
            ..q.clone()
        },
        &ids[1..3],
        4,
    )
    .await?;
    assert_episodes(
        &pool,
        &ItemQuery {
            limit: Some(0),
            ..q.clone()
        },
        &[],
        4,
    )
    .await?;
    assert_episodes(
        &pool,
        &ItemQuery {
            series_id: None,
            season_id: Some(season),
            policy_blocked_tags: Some(vec![" FAMILY ".into()]),
            policy_tag_blocking_mode_inclusive: true,
            parental_rating_limit: Some(8),
            ..q
        },
        &ids[1..3],
        2,
    )
    .await?;

    let catalog = insert_test_library(&pool, "Search", "movies").await;
    for (i, title) in ["猫", "黑貓", "蝙蝠侠", "D.", "Day"].iter().enumerate() {
        let mut movie = empty_media_insert((*title).into(), "Movie", catalog);
        movie.path = Some(format!("/media/{catalog}/{i}.mkv"));
        items::insert(&pool, &movie).await?;
    }
    for (term, total) in [("猫", 2), ("貓", 2), ("蝙蝠侠", 1), ("d", 2), ("d.", 2)] {
        for start_index in [0, 100] {
            let page = items::query_items(
                &pool,
                &ItemQuery {
                    library_id: Some(catalog),
                    item_types: Some(vec!["Movie".into(), "Series".into()]),
                    name_contains: Some(term.into()),
                    enable_chinese_search: true,
                    collapse_media_versions: true,
                    start_index,
                    limit: Some(1),
                    ..Default::default()
                },
            )
            .await?;
            assert_eq!(page.total_count, total, "{term}, offset {start_index}");
            assert_eq!(page.items.len(), usize::from(start_index == 0));
        }
    }
    Ok(())
}
