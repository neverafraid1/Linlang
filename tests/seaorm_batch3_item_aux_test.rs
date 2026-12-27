//! Catalog counts, TV hierarchy propagation, and recommendations.

use crate::common::{
    empty_media_insert, insert_test_library, insert_test_series_and_episodes, test_pool_with_size,
    unique_tmdb_id,
};
use anyhow::Result;
use chrono::{Duration, Utc};
use emby_core::error::AppResult;
use emby_db::repo::{items, playstate, users};
use serde_json::{Value, json};
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn series_and_season_name_propagation_normalizes_non_object_extra_data_and_refreshes_search_keys()
-> Result<()> {
    let pool = test_pool_with_size(1).await;
    let library = insert_test_library(&pool, "Series propagation", "tvshows").await;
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

    // The migrated column is NOT NULL. Shadow only this connection's fixture
    // to exercise legacy SQL NULL without relaxing the shared constraint.
    sqlx::query(
        "CREATE TEMP TABLE media_entities AS
         SELECT id, library_id, type, name, original_title, sort_name, provider_ids,
                parent_id, season_id, series_id, parent_index_number, index_number,
                extra_data, search_text, pinyin_sort_name, date_modified
         FROM public.media_entities WHERE library_id = $1",
    )
    .bind(library)
    .execute(&pool)
    .await?;
    sqlx::query(
        "UPDATE media_entities SET parent_id = $1, season_id = $1,
            extra_data = CASE WHEN index_number = 2 THEN NULL ELSE '[]'::jsonb END,
            search_text = 'stale', pinyin_sort_name = 'stale'
         WHERE type = 'Episode' AND library_id = $2",
    )
    .bind(season_id)
    .bind(library)
    .execute(&pool)
    .await?;

    let hierarchy: AppResult<_> = items::series_hierarchy(&pool, episodes[0]).await;
    let hierarchy = hierarchy?.expect("episode has a series");
    assert_eq!(hierarchy.provider_ids, json!({"Tmdb": tmdb.to_string()}));
    assert_eq!(
        (hierarchy.parent_index_number, hierarchy.index_number),
        (Some(1), Some(2))
    );
    assert!(items::series_hierarchy(&pool, series_id).await?.is_none());

    let renamed: AppResult<()> =
        items::propagate_series_name(&pool, series_id, "三体：重制版").await;
    renamed?;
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
        assert_eq!(extra["SeriesName"], "三体：重制版");
        assert!(text.contains("三体") && text.contains("santi"), "{text}");
    }
    assert_eq!(after_series[0].2, "kai duan");
    assert_eq!(after_series[1].2, "zhong dian");

    let renamed: AppResult<()> =
        items::propagate_season_name(&pool, season_id, "第一季·特别篇").await;
    renamed?;
    let after_season = rows().await?;
    assert_eq!(after_season.len(), 2);
    for (extra, text, _) in after_season {
        assert_eq!(extra["SeriesName"], "三体：重制版");
        assert_eq!(extra["SeasonName"], "第一季·特别篇");
        assert!(
            text.contains("三体") && text.contains("santi") && text.contains("特别篇"),
            "{text}"
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn library_item_counts_fast_vs_filtered_and_user_taste_profile_episode_rollup() -> Result<()>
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
    playstate::mark_played_many(&pool, user, &[episodes[0], recent], Utc::now()).await?;
    playstate::set_favorite(&pool, user, episodes[1], true).await?;
    playstate::mark_played(&pool, user, old, Utc::now() - Duration::days(45)).await?;

    sqlx::query("SET plan_cache_mode = force_generic_plan")
        .execute(&pool)
        .await?;
    let tags = [" SPACE ".to_owned(), " ".to_owned()];
    let counts = async |favorite, rating, tagged: Option<bool>| -> Result<_> {
        let mut rows = items::count_by_type_for_user_in_libraries(
            &pool,
            None,
            Some(&libraries),
            Some(user),
            favorite,
            rating,
            tagged.map(|_| tags.as_slice()),
            tagged.unwrap_or(false),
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
    items::refresh_library_item_counts(&pool, tv).await?;
    // An incomplete rollup must still include the unrefreshed movie library.
    assert_eq!(counts(None, None, None).await?, all);
    items::refresh_library_item_counts(&pool, movies).await?;
    assert_eq!(counts(None, None, None).await?, all);

    // Make the fast path observable. Policy and favorite filters must still
    // count live rows, including the episodes' inherited TV-MA rating.
    sqlx::query("UPDATE library_item_counts SET item_count = 7 WHERE library_id = $1")
        .bind(movies)
        .execute(&pool)
        .await?;
    assert_eq!(counts(None, None, None).await?[1], ("Movie".into(), 7));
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
    items::refresh_library_item_counts(&pool, movies).await?;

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
