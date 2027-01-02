//! Catalog counts, TV hierarchy reads, and recommendations.

use crate::common::{
    empty_media_insert, insert_test_library, insert_test_series_and_episodes, test_pool_with_size,
    unique_tmdb_id,
};
use anyhow::Result;
use chrono::{Duration, Utc};
use emby_db::error::DbResult;
use emby_db::repo::{items, playstate, users};
use serde_json::{Value, json};
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn series_and_season_renames_keep_episode_search_keys_local() -> Result<()> {
    let pool = test_pool_with_size(1).await;
    let library = insert_test_library(&pool, "Series renames", "tvshows").await;
    let tmdb = unique_tmdb_id();
    let (series_id, episodes) = insert_test_series_and_episodes(
        &pool,
        library,
        "Original",
        tmdb,
        30_000_000_000,
        &[(1, 2, "开端"), (1, 3, "终点")],
    )
    .await;
    let mut season = empty_media_insert("Season 1".into(), "Season", library);
    season.is_folder = true;
    season.is_synthetic = true;
    season.parent_id = Some(series_id);
    season.series_id = Some(series_id);
    season.index_number = Some(1);
    let season_id = items::insert(&pool, &season).await?;

    // The season owns the season number. Stale parsing hints must not override it.
    sqlx::query(
        "UPDATE media_entities SET tv_parent_id = (SELECT entity_id FROM media_versions WHERE id=$1),
            tv_parent_type='Season', observed_season_number=7,
            extra_data = jsonb_build_object('SeriesName','ImportedAlias','SeasonName','Season 1')
         WHERE type = 'Episode' AND library_id = $2",
    ).bind(season_id).bind(library).execute(&pool).await?;

    let hierarchy: DbResult<_> = items::series_hierarchy(&pool, episodes[0]).await;
    let hierarchy = hierarchy?.expect("episode has a series");
    assert_eq!(hierarchy.provider_ids, json!({"Tmdb": tmdb.to_string()}));
    assert_eq!(
        (hierarchy.parent_index_number, hierarchy.index_number),
        (Some(1), Some(2))
    );
    assert!(items::series_hierarchy(&pool, series_id).await?.is_none());

    items::MediaItemUpdate {
        name: Some("三体：重制版".into()),
        ..Default::default()
    }
    .apply_unlocked(&pool, series_id)
    .await?;
    let rows = || {
        sqlx::query_as::<_, (Value, String, String)>(
            "SELECT extra_data, search_text, pinyin_sort_name FROM media_entities
             WHERE type = 'Episode' AND library_id = $1 ORDER BY index_number",
        )
        .bind(library)
        .fetch_all(&pool)
    };
    let after_series = rows().await?;
    assert_eq!(after_series.len(), 2);
    for (extra, text, _) in &after_series {
        assert_eq!(extra["SeriesName"], "ImportedAlias");
        assert!(!text.contains("三体") && !text.contains("santi"), "{text}");
    }
    assert!(after_series[0].1.contains("kaiduan"));
    assert_eq!(after_series[0].2, "kai duan");
    assert_eq!(after_series[1].2, "zhong dian");

    items::MediaItemUpdate {
        name: Some("第一季·特别篇".into()),
        ..Default::default()
    }
    .apply_unlocked(&pool, season_id)
    .await?;
    assert_eq!(
        rows().await?,
        after_series,
        "renames must not rewrite episodes"
    );
    for id in &episodes {
        let item = items::get_by_id(&pool, *id).await?.unwrap();
        assert_eq!(item.series_name.as_deref(), Some("三体：重制版"));
        assert_eq!(item.season_name.as_deref(), Some("第一季·特别篇"));
    }

    let matching = async |term: &str, chinese: bool| -> Result<i64> {
        let query = items::ItemQuery {
            library_id: Some(library),
            item_type: Some("Episode".into()),
            name_contains: Some(term.into()),
            enable_chinese_search: chinese,
            ..Default::default()
        };
        Ok(items::query_items(&pool, &query).await?.total_count)
    };
    for term in ["santi", "三体", "特", "特别篇"] {
        assert_eq!(matching(term, true).await?, 2, "{term}");
    }
    assert_eq!(matching("三体", false).await?, 2);
    assert_eq!(matching("santi", false).await?, 0);
    // The parent still has a searchable sort name. A stale imported label
    // stored on the child alone must not qualify as another title.
    assert_eq!(matching("Original", true).await?, 2);
    assert_eq!(matching("ImportedAlias", true).await?, 0);
    items::update_metadata(
        &pool,
        series_id,
        &items::MediaItemUpdate {
            name: Some("远方".into()),
            ..Default::default()
        },
    )
    .await?;
    assert_eq!(matching("santi", true).await?, 0);
    assert_eq!(matching("yuanfang", true).await?, 2);

    // A full rescan of the same files must not rewrite their imported labels.
    let path = items::get_by_id(&pool, episodes[0])
        .await?
        .unwrap()
        .path
        .unwrap();
    let mut existing = items::get_scanner_items_by_paths(&pool, library, &[path])
        .await?
        .pop()
        .unwrap();
    let scan = items::ScanUpdate {
        episode: Some(items::ScannedEpisode {
            series_id,
            season_id,
            index_number: Some(2),
            index_number_end: None,
            parent_index_number: Some(1),
            managed_extra_patch: json!({"SeriesName": "远方", "SeasonName": "第一季·特别篇"}),
        }),
        ..Default::default()
    };
    assert!(!existing.apply_scan(&pool, scan).await?.unwrap().changed);
    assert_eq!(rows().await?, after_series);

    // A linked parent supplies the title even when the scanner supplied no labels.
    sqlx::query(
        "UPDATE media_entities SET extra_data = CASE WHEN index_number = 2 THEN 'null'::jsonb ELSE '[]'::jsonb END
         WHERE type = 'Episode' AND library_id = $1",
    ).bind(library).execute(&pool).await?;
    for id in episodes {
        let item = items::get_by_id(&pool, id).await?.unwrap();
        assert_eq!(item.series_name.as_deref(), Some("远方"));
        assert_eq!(item.season_name.as_deref(), Some("第一季·特别篇"));
    }
    emby_db::repo::libraries::delete(&pool, library).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn live_counts_unrestricted_vs_filtered_and_user_taste_profile_episode_rollup() -> Result<()>
{
    let pool = test_pool_with_size(1).await;
    let user = users::insert(
        &pool,
        &Uuid::new_v4().to_string(),
        "",
        &json!({}),
        &json!({}),
    )
    .await?;
    let tv = insert_test_library(&pool, "Taste TV", "tvshows").await;
    let movies = insert_test_library(&pool, "Taste movies", "movies").await;
    let libraries = [tv, movies];
    let (_, episodes) = insert_test_series_and_episodes(
        &pool,
        tv,
        "Taste",
        unique_tmdb_id(),
        30_000_000_000,
        &[(1, 1, "One"), (1, 2, "Two")],
    )
    .await;
    sqlx::query(
        r#"UPDATE media_entities SET official_rating = 'TV-MA', genres = '["Sci-Fi"]',
           studios = '[{"Name":"Orbit"}]', tags = '["Space"]'
           WHERE library_id = $1 AND type = 'Series'"#,
    )
    .bind(tv)
    .execute(&pool)
    .await?;
    let mut movie = empty_media_insert("Recent".into(), "Movie", movies);
    movie.path = Some(format!("/media/{movies}/recent.mkv"));
    movie.genres = json!(["Drama"]);
    movie.official_rating = Some("PG".into());
    let recent = items::insert(&pool, &movie).await?;
    movie.name = "Old".into();
    movie.path = Some(format!("/media/{movies}/old.mkv"));
    movie.genres = json!(["Comedy"]);
    movie.tags = json!(["Space"]);
    movie.official_rating = Some("R".into());
    let old = items::insert(&pool, &movie).await?;
    playstate::set_played_many(&pool, user, &[episodes[0], recent], Some(Utc::now())).await?;
    playstate::set_favorite(&pool, user, episodes[1], true).await?;
    playstate::mark_played(&pool, user, old, Utc::now() - Duration::days(45)).await?;

    sqlx::query("SET plan_cache_mode = force_generic_plan")
        .execute(&pool)
        .await?;
    let tags = [" SPACE ".to_owned(), " ".to_owned()];
    let counts = async |favorite, rating, tagged: Option<bool>| -> Result<_> {
        let mut rows = items::count_by_type_for_user_in_libraries_with_policy(
            &pool,
            None,
            Some(&libraries),
            Some(user),
            favorite,
            emby_db::repo::VisibilityPolicy {
                parental_rating_limit: rating,
                blocked_tags: tagged.map(|_| tags.as_slice()),
                tag_blocking_mode_inclusive: tagged.unwrap_or(false),
                ..Default::default()
            },
        )
        .await?;
        rows.sort();
        Ok(rows)
    };
    let all = vec![
        ("Episode".into(), 2),
        ("Movie".into(), 2),
        ("Series".into(), 1),
    ];
    assert_eq!(counts(None, None, None).await?, all);
    // Visibility filters include inherited TV-MA ratings.
    assert_eq!(
        counts(Some(true), None, None).await?,
        [("Episode".into(), 1)]
    );
    assert_eq!(
        counts(Some(false), None, None).await?,
        [
            ("Episode".into(), 1),
            ("Movie".into(), 2),
            ("Series".into(), 1)
        ]
    );
    assert_eq!(counts(None, Some(5), None).await?, [("Movie".into(), 1)]);
    assert_eq!(
        counts(None, None, Some(true)).await?,
        [("Movie".into(), 1), ("Series".into(), 1)]
    );
    assert_eq!(
        counts(None, None, Some(false)).await?,
        [("Episode".into(), 2), ("Movie".into(), 1)]
    );

    let profile = items::load_user_taste_profile(&pool, user, 30, &libraries).await?;
    assert_eq!(profile.seed_count, 2);
    // Two episodes (one favorite) roll up to one series with weight 3.5.
    assert_eq!(
        profile.top_genres,
        [("sci-fi".into(), 10.0), ("drama".into(), 2.0 / 3.5 * 10.0)]
    );
    assert_eq!(profile.top_studios, [("orbit".into(), 5.0)]);
    assert_eq!(profile.top_tags, [("space".into(), 5.0)]);
    let tv_only = items::load_user_taste_profile(&pool, user, 30, &[tv]).await?;
    assert_eq!(tv_only.top_genres, [("sci-fi".into(), 10.0)]);
    let movies_only = items::load_user_taste_profile(&pool, user, 30, &[movies]).await?;
    assert_eq!(movies_only.top_genres, [("drama".into(), 10.0)]);
    let extended = items::load_user_taste_profile(&pool, user, 60, &[movies]).await?;
    assert_eq!(
        extended.top_genres,
        [("comedy".into(), 10.0), ("drama".into(), 10.0)]
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn tv_parent_rename_serializes_with_delete_and_cross_library_links_are_rejected() -> Result<()>
{
    let pool = test_pool_with_size(3).await;
    for season in [false, true] {
        let child = insert_test_library(&pool, "Child", "tvshows").await;
        let parent = insert_test_library(&pool, "Parent", "tvshows").await;
        let (series_id, _) =
            insert_test_series_and_episodes(&pool, parent, "Original", unique_tmdb_id(), 0, &[])
                .await;
        let mut folder = empty_media_insert("Season 1".into(), "Season", parent);
        folder.is_folder = true;
        folder.is_synthetic = true;
        folder.parent_id = Some(series_id);
        folder.series_id = Some(series_id);
        folder.index_number = Some(1);
        let season_id = items::insert(&pool, &folder).await?;
        let mut episode = empty_media_insert("Child".into(), "Episode", child);
        episode.series_id = Some(series_id);
        episode.season_id = Some(season_id);
        assert!(matches!(
            items::insert(&pool, &episode).await,
            Err(emby_db::DbError::ValidationError(_))
        ));
        episode.library_id = parent;
        let episode_id = items::insert(&pool, &episode).await?;
        let version = if season { season_id } else { series_id };
        let update = items::MediaItemUpdate {
            name: Some("Renamed".into()),
            ..Default::default()
        };
        crate::common::assert_metadata_serializes_with_delete(&pool, version, &[parent], async {
            items::update_metadata(&pool, version, &update)
                .await
                .map(|_| ())
        })
        .await?;
        assert!(items::get_by_id(&pool, episode_id).await?.is_none());
        assert!(items::get_by_id(&pool, version).await?.is_none());
        emby_db::repo::libraries::delete(&pool, child).await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn episode_reads_follow_committed_parent_moves_and_renames() -> Result<()> {
    let pool = test_pool_with_size(2).await;
    let parent = insert_test_library(&pool, "Before", "tvshows").await;
    let (series, episodes) = insert_test_series_and_episodes(
        &pool,
        parent,
        "Series",
        unique_tmdb_id(),
        0,
        &[(1, 1, "Child")],
    )
    .await;
    let (other, _) =
        insert_test_series_and_episodes(&pool, parent, "Other", unique_tmdb_id(), 0, &[]).await;
    let child = items::entity_id_for_version(&pool, episodes[0])
        .await?
        .unwrap();
    let mut movement = pool.begin().await?;
    sqlx::query("UPDATE media_entities SET tv_parent_id = (SELECT entity_id FROM media_versions WHERE id=$1) WHERE id = $2")
        .bind(other)
        .bind(child)
        .execute(&mut *movement)
        .await?;
    let before = items::get_by_id(&pool, episodes[0]).await?.unwrap();
    assert_eq!(before.series_id, Some(series));
    assert_eq!(before.series_name.as_deref(), Some("Series"));
    movement.commit().await?;

    let other_entity = items::entity_id_for_version(&pool, other).await?.unwrap();
    let mut rename = pool.begin().await?;
    sqlx::query("UPDATE media_entities SET name='New parent' WHERE id=$1")
        .bind(other_entity)
        .execute(&mut *rename)
        .await?;
    let moved = items::get_by_id(&pool, episodes[0]).await?.unwrap();
    assert_eq!(moved.series_id, Some(other));
    assert_eq!(moved.series_name.as_deref(), Some("Other"));
    rename.commit().await?;

    let renamed = items::get_by_id(&pool, episodes[0]).await?.unwrap();
    assert_eq!(renamed.series_name.as_deref(), Some("New parent"));
    assert_eq!(
        renamed.to_deleted_webhook_summary().series_name,
        renamed.series_name
    );
    assert_eq!(renamed.extra_data, before.extra_data);
    emby_db::repo::libraries::delete(&pool, parent).await?;
    Ok(())
}
