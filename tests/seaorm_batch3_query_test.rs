//! Catalog reads across representative versions, user state, paging, and search.
use crate::common::{empty_media_insert, insert_test_library, test_pool_with_size, unique_tmdb_id};
use anyhow::Result;
use emby_db::repo::{
    items::{self, ItemQuery, UserTasteProfile, VirtualLibraryQuery},
    people, playstate, users,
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
    let mut targets = items::query_matching_targets(pool, q).await?;
    let mut pairs: Vec<_> = page
        .items
        .iter()
        .map(|row| (row.entity_id, row.id))
        .collect();
    if q.virtual_rule.as_ref().is_none_or(|rule| {
        rule.pinned_item_ids.is_empty()
            && rule.deterministic_random_seed.is_none()
            && rule.max_pool_items.is_none()
            && rule.taste_profile.is_none()
    }) {
        targets.sort_unstable();
        pairs.sort_unstable();
    }
    assert_eq!(targets, pairs);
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
    movie.width = Some(1280);
    let a = items::insert(&pool, &movie).await?;
    movie.path = Some(format!("/media/{library}/b.mkv"));
    movie.width = Some(3840);
    let b = items::insert(&pool, &movie).await?;
    items::merge_versions_into_primary(&pool, a, &[b]).await?;
    let entities = items::entity_ids_for_versions(&pool, &[a, b]).await?;
    assert_eq!(entities[&a], entities[&b]);
    let keys: std::collections::HashMap<i64, i64> =
        items::get_by_ids_projected(&pool, &[a, b], items::MediaItemFields::BASIC)
            .await?
            .into_iter()
            .map(|row| (row.id, row.content_id))
            .collect();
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
    // Only the secondary passes the width filter. Both uncapped and bounded
    // virtual rules must select a rule-eligible representative version, while
    // pure entity-level rules keep the lean primary-version SQL fast path.
    let mut wide = ItemQuery {
        virtual_rule: Some(VirtualLibraryQuery {
            min_video_width: Some(3840),
            ..Default::default()
        }),
        ..base.clone()
    };
    assert_eq!(items::query_ordered_version_ids(&pool, &wide).await?, [b]);
    assert_eq!(
        items::query_matching_targets(&pool, &wide).await?,
        [(entities[&a], b)]
    );
    wide.virtual_rule.as_mut().unwrap().max_pool_items = Some(1);
    assert_eq!(
        items::query_matching_targets(&pool, &wide).await?,
        [(entities[&a], b)]
    );
    let drama = ItemQuery {
        virtual_rule: Some(VirtualLibraryQuery {
            required_genres_any: Some(vec!["Drama".into()]),
            ..Default::default()
        }),
        ..base.clone()
    };
    let fresh_entity = items::entity_ids_for_versions(&pool, &[fresh]).await?[&fresh];
    assert_eq!(
        items::query_matching_targets(&pool, &drama).await?,
        [(fresh_entity, fresh)]
    );
    let membership: String = sqlx::query_scalar(
        r#"SELECT statement FROM pg_prepared_statements
         WHERE statement LIKE 'SELECT "media_items"."id", "media_items"."primary_version_id" FROM "media_entities"%'"#,
    )
    .fetch_one(&pool)
    .await?;
    assert!(!membership.contains("DISTINCT ON"), "{membership}");
    assert!(!membership.contains("ORDER BY"), "{membership}");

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
    // Different per-rule filters, caps and empty grants must not turn into
    // one trip per folder. Count actual executions on this one-connection pool.
    let count_calls = || {
        sqlx::query_scalar::<_, i64>(
            "SELECT COALESCE(sum(custom_plans + generic_plans), 0)::bigint
             FROM pg_prepared_statements
             WHERE statement LIKE '%catalog_entries%' AND statement NOT LIKE '%pg_prepared_statements%'",
        )
        .fetch_one(&pool)
    };
    let before = count_calls().await?;
    let counts = items::count_rule_libraries(
        &pool,
        vec![
            (1, base.clone()),
            (2, wide.clone()),
            (
                3,
                ItemQuery {
                    virtual_rule: Some(rule.clone()),
                    ..base.clone()
                },
            ),
            (
                4,
                ItemQuery {
                    force_empty: true,
                    ..base.clone()
                },
            ),
        ],
    )
    .await?;
    assert_eq!(
        (counts[&1], counts[&2], counts[&3], counts[&4]),
        (2, 1, 1, 0)
    );
    assert_eq!(count_calls().await? - before, 1);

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
            fields: items::MediaItemFields::BASIC,
            limit: Some(1),
            ..q.clone()
        };
        let selected = if q.virtual_rule.is_some() { b } else { a };
        assert_projections(&pool, &search, &[selected]).await?;
        for (is_played, is_favorite) in [(Some(false), None), (None, Some(false))] {
            let expected_filtered = if q.virtual_rule.is_some() {
                // Under fixed-pool virtual library semantics (M5-P2-11), `b` fills the
                // 1-slot Stage 1 pool, so Stage 2 client filters must not refill `fresh`.
                &[][..]
            } else {
                &[fresh][..]
            };
            assert_projections(
                &pool,
                &ItemQuery {
                    is_played,
                    is_favorite,
                    ..q.clone()
                },
                expected_filtered,
            )
            .await?;
        }
    }
    let requested = ItemQuery {
        ids: Some(vec![a, fresh, a, i64::MAX]),
        order_by_ids: true,
        ..base.clone()
    };
    assert_projections(&pool, &requested, &[a, fresh]).await?;
    // The virtual rule still chooses its top item before presentation order.
    let capped = ItemQuery {
        virtual_rule: Some(VirtualLibraryQuery {
            max_pool_items: Some(1),
            ..Default::default()
        }),
        ..requested
    };
    assert_projections(&pool, &capped, &[fresh]).await?;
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
    let lite = items::query_episode_page(
        pool,
        &ItemQuery {
            fields: items::MediaItemFields {
                overview: true,
                provider_ids: true,
                ..items::MediaItemFields::BASIC
            },
            ..q.clone()
        },
    )
    .await?;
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
        assert_eq!(row.run_time_ticks, Some(43_000_000));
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
        let version = items::insert(&pool, &ep).await?;
        crate::common::set_artwork(
            &pool,
            version,
            &[("Primary", "cover"), ("Backdrop", "wide")],
        )
        .await;
        ids.push(version);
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
            ..q.clone()
        },
        &ids[1..3],
        2,
    )
    .await?;

    // Oversized inherited ratings must be treated as unknown without
    // attempting an overflowing integer cast.
    sqlx::query(
        "UPDATE media_entities SET official_rating = CASE WHEN type = 'Series'
         THEN '999999999999999999999999' ELSE NULL END WHERE library_id = $1",
    )
    .bind(library)
    .execute(&pool)
    .await?;
    assert_episodes(
        &pool,
        &ItemQuery {
            parental_rating_limit: Some(9),
            ..q
        },
        &[],
        0,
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

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn filtered_people_page_selects_only_requested_profiles_in_sql() -> Result<()> {
    let pool = test_pool_with_size(1).await;
    let library = insert_test_library(&pool, "Profile filters", "movies").await;
    let stubs = ["Alice", "Bob", "Chris", "Drew"].map(|name| people::PersonStub {
        identity_key: format!("actor-{library}-{name}"),
        name: name.into(),
        provider_ids: json!({"Example": format!("{library}-{name}")}),
        image_url: None,
    });
    let keys = people::upsert_person_stubs_keys(&pool, &stubs).await?;
    // Unchanged stubs do not trigger an UPDATE but still count as persisted.
    assert_eq!(people::upsert_person_stubs_keys(&pool, &stubs).await?, keys);
    sqlx::query("UPDATE people SET overview = repeat(name, 100) WHERE identity_key = ANY($1)")
        .bind(&keys)
        .execute(&pool)
        .await?;
    let mut movie = empty_media_insert("Cast".into(), "Movie", library);
    movie.path = Some(format!("/media/{library}/cast.mkv"));
    movie.people = json!(
        stubs
            .iter()
            .map(|stub| json!({
                "Id": stub.identity_key, "Name": stub.name, "Type": "Actor"
            }))
            .collect::<Vec<_>>()
    );
    items::insert(&pool, &movie).await?;

    let bob = people::get_by_identity(&pool, &stubs[1].identity_key)
        .await?
        .unwrap();
    let q = ItemQuery {
        sort_by: Some("Name".into()),
        sort_order: Some("Descending".into()),
        start_index: 1,
        limit: Some(2),
        exclude_ids: Some(vec![bob.id]),
        ..Default::default()
    };
    let page = people::filtered_people_page(&pool, &[library], Default::default(), &q, None, false)
        .await?;
    assert_eq!(page.total_count, 3);
    assert_eq!(
        page.items
            .iter()
            .map(|row| row.name.as_str())
            .collect::<Vec<_>>(),
        ["Chris", "Alice"]
    );
    for row in page.items {
        assert_eq!(row.overview, Some(row.name.repeat(100)));
        assert_eq!(
            row.provider_ids["Example"],
            format!("{library}-{}", row.name)
        );
    }
    let page = people::filtered_people_page(
        &pool,
        &[library],
        Default::default(),
        &q,
        Some(Default::default()),
        false,
    )
    .await?;
    assert_eq!(page.items.len(), 2);
    for row in page.items {
        assert!(row.overview.is_none());
        assert_eq!(row.provider_ids, json!({}));
    }
    let filtered = ItemQuery {
        provider_id_presence: vec![("Example".into(), true), ("Missing".into(), false)],
        any_provider_id_equals: Some(vec![("Example".into(), format!(" {library}-aLicE "))]),
        ..Default::default()
    };
    let page = people::filtered_people_page(
        &pool,
        &[library],
        Default::default(),
        &filtered,
        Some(Default::default()),
        false,
    )
    .await?;
    assert_eq!(page.total_count, 1);
    assert_eq!(page.items[0].name, "Alice");
    let wrong = ItemQuery {
        any_provider_id_equals: Some(vec![("Example".into(), "No match".into())]),
        ..filtered
    };
    let page =
        people::filtered_people_page(&pool, &[library], Default::default(), &wrong, None, false)
            .await?;
    assert!(page.items.is_empty());
    Ok(())
}
