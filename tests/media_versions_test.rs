//! Integration coverage for canonical media entities, presentations, and playable versions.

use crate::common::{TestApp, test_pool, test_pool_with_size};
use emby_db::repo::items::{self, MediaItemInsert, MediaItemUpdate};
use serde_json::json;
use std::sync::Arc;
use uuid::Uuid;

fn movie_version(library_id: i64, name: &str, path: &str, source_group: &str) -> MediaItemInsert {
    MediaItemInsert {
        name: name.into(),
        sort_name: Some(name.to_lowercase()),
        item_type: "Movie".into(),
        library_id,
        path: Some(path.into()),
        source_group: Some(source_group.into()),
        provider_ids: json!({}),
        people: json!([]),
        genres: json!([]),
        studios: json!([]),
        tags: json!([]),
        chapters: json!([]),
        external_urls: json!([]),
        remote_trailers: json!([]),
        locked_fields: json!([]),
        extra_data: json!({}),
        media_sources: json!([]),
        media_streams: json!([]),
        ..Default::default()
    }
}

fn episode_version(
    library_id: i64,
    series_id: i64,
    season_id: i64,
    name: &str,
    path: &str,
) -> MediaItemInsert {
    MediaItemInsert {
        name: name.into(),
        sort_name: Some(name.to_lowercase()),
        item_type: "Episode".into(),
        library_id,
        parent_id: Some(season_id),
        series_id: Some(series_id),
        season_id: Some(season_id),
        index_number: Some(1),
        parent_index_number: Some(1),
        path: Some(path.into()),
        provider_ids: json!({}),
        people: json!([]),
        genres: json!([]),
        studios: json!([]),
        tags: json!([]),
        chapters: json!([]),
        external_urls: json!([]),
        remote_trailers: json!([]),
        locked_fields: json!([]),
        extra_data: json!({ "SeriesName": "Versioned Series", "SeasonName": "Season 1" }),
        media_sources: json!([{
            "Id": format!("source-{}", Uuid::new_v4()),
            "Path": path,
            "Name": name,
            "Protocol": "File",
            "Container": "mkv",
            "SupportsDirectPlay": true,
            "SupportsDirectStream": true,
            "SupportsTranscoding": true
        }]),
        media_streams: json!([]),
        ..Default::default()
    }
}

fn tmdb_update(name: &str, tmdb_id: &str) -> MediaItemUpdate {
    MediaItemUpdate {
        name: Some(name.into()),
        sort_name: Some(name.to_lowercase()),
        provider_ids: Some(json!({ "Tmdb": tmdb_id })),
        ..Default::default()
    }
}

fn synthetic_hierarchy_version(
    library_id: i64,
    name: &str,
    item_type: &str,
    parent_id: Option<i64>,
    series_id: Option<i64>,
) -> MediaItemInsert {
    MediaItemInsert {
        name: name.into(),
        sort_name: Some(name.to_lowercase()),
        item_type: item_type.into(),
        parent_id,
        series_id,
        library_id,
        is_folder: true,
        is_synthetic: true,
        provider_ids: json!({}),
        people: json!([]),
        genres: json!([]),
        studios: json!([]),
        tags: json!([]),
        chapters: json!([]),
        external_urls: json!([]),
        remote_trailers: json!([]),
        locked_fields: json!([]),
        extra_data: json!({}),
        media_sources: json!([]),
        media_streams: json!([]),
        ..Default::default()
    }
}

#[tokio::test]
#[ignore = "requires PostgreSQL (run with --include-ignored)"]
async fn duplicate_synthetic_series_collapses_into_the_canonical_hierarchy() {
    let pool = test_pool().await;

    let suffix = Uuid::new_v4().simple().to_string();
    let library_id: i64 = sqlx::query_scalar(
        "INSERT INTO libraries (name, type) VALUES ($1, 'tvshows') RETURNING id",
    )
    .bind(format!("Synthetic hierarchy merge {suffix}"))
    .fetch_one(&pool)
    .await
    .expect("Cannot create test library");

    let target_series = items::insert(
        &pool,
        &synthetic_hierarchy_version(library_id, "Sex Education", "Series", None, None),
    )
    .await
    .expect("Cannot create canonical series");
    items::update_metadata(&pool, target_series, &tmdb_update("性爱自修室", "81356"))
        .await
        .expect("Cannot identify canonical series");

    let duplicate_series = items::insert(
        &pool,
        &synthetic_hierarchy_version(library_id, "Sex Education", "Series", None, None),
    )
    .await
    .expect("Cannot create duplicate series");
    let duplicate_season = items::insert(
        &pool,
        &synthetic_hierarchy_version(
            library_id,
            "Season 1",
            "Season",
            Some(duplicate_series),
            Some(duplicate_series),
        ),
    )
    .await
    .expect("Cannot create duplicate season");

    let canonical_version =
        items::update_metadata(&pool, duplicate_series, &tmdb_update("性爱自修室", "81356"))
            .await
            .expect("Cannot merge duplicate synthetic series");
    assert_eq!(canonical_version, target_series);
    assert!(
        items::get_by_id(&pool, duplicate_series)
            .await
            .expect("Cannot query duplicate series")
            .is_none()
    );

    let season = items::get_by_id(&pool, duplicate_season)
        .await
        .expect("Cannot load child season")
        .expect("Child season disappeared");
    assert_eq!(season.parent_id, Some(target_series));
    assert_eq!(season.series_id, Some(target_series));
    assert!(!season.is_playable());
    let synthetic_series_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM media_versions WHERE entity_id = (SELECT entity_id FROM media_versions WHERE id = $1) AND is_synthetic",
    )
    .bind(target_series)
    .fetch_one(&pool)
    .await
    .expect("Cannot count canonical synthetic versions");
    assert_eq!(synthetic_series_count, 1);

    sqlx::query("DELETE FROM libraries WHERE id = $1")
        .bind(library_id)
        .execute(&pool)
        .await
        .expect("Cannot remove test library");
}

#[tokio::test]
#[ignore = "requires PostgreSQL (run with --include-ignored)"]
async fn source_group_versions_share_metadata_but_keep_presentations_separate() {
    let pool = test_pool().await;

    let suffix = Uuid::new_v4().simple().to_string();
    let library_id: i64 =
        sqlx::query_scalar("INSERT INTO libraries (name, type) VALUES ($1, 'movies') RETURNING id")
            .bind(format!("Canonical versions {suffix}"))
            .fetch_one(&pool)
            .await
            .expect("Cannot create test library");

    let make_version = |name: &str, path: &str, source_group: &str| MediaItemInsert {
        name: name.into(),
        sort_name: Some("train to busan".into()),
        item_type: "Movie".into(),
        library_id,
        path: Some(path.into()),
        source_group: Some(source_group.into()),
        provider_ids: json!({}),
        people: json!([]),
        genres: json!([]),
        studios: json!([]),
        tags: json!([]),
        chapters: json!([]),
        external_urls: json!([]),
        remote_trailers: json!([]),
        locked_fields: json!([]),
        extra_data: json!({}),
        media_sources: json!([{
            "Id": format!("source-{}", Uuid::new_v4()),
            "Path": path,
            "Name": name,
            "Protocol": "File",
            "Container": "mkv",
            "SupportsDirectPlay": true,
            "SupportsDirectStream": true,
            "SupportsTranscoding": true
        }]),
        media_streams: json!([]),
        ..Default::default()
    };
    let first_id = items::insert(
        &pool,
        &make_version(
            "Train to Busan 1080p",
            "/media/Train to Busan (2016)/Train to Busan 1080p.mkv",
            "/media/Train to Busan (2016)",
        ),
    )
    .await
    .expect("Cannot create first version");
    let second_id = items::insert(
        &pool,
        &make_version(
            "Train to Busan 2160p",
            "/media/Train to Busan (2016)/Train to Busan 2160p.mkv",
            "/media/Train to Busan (2016)",
        ),
    )
    .await
    .expect("Cannot create second version");
    let third_id = items::insert(
        &pool,
        &make_version(
            "Train to Busan director's cut",
            "/media/Archive/Train to Busan (2016)/Train to Busan director's cut.mkv",
            "/media/Archive/Train to Busan (2016)",
        ),
    )
    .await
    .expect("Cannot create third version");

    let first_before = items::get_by_id(&pool, first_id)
        .await
        .expect("Cannot load first version")
        .expect("First version disappeared");
    let second_before = items::get_by_id(&pool, second_id)
        .await
        .expect("Cannot load second version")
        .expect("Second version disappeared");
    let third_before = items::get_by_id(&pool, third_id)
        .await
        .expect("Cannot load third version")
        .expect("Third version disappeared");
    assert_eq!(first_before.entity_id, second_before.entity_id);
    // Details and PlaybackInfo must preserve the already authorized physical
    // version, even if it is not the first version in the media source list.
    let mut requested = second_before.clone();
    requested.overview = Some("already loaded".into());
    let (versions, position) = items::playback_versions(&pool, requested).await.unwrap();
    assert_eq!(position, 1);
    assert_eq!(
        versions.iter().map(|v| v.id).collect::<Vec<_>>(),
        [first_id, second_id]
    );
    assert_eq!(
        versions[position].overview.as_deref(),
        Some("already loaded")
    );
    assert_eq!(versions[0].media_sources, first_before.media_sources);
    assert_eq!(versions[0].media_streams, first_before.media_streams);
    assert_eq!(versions[0].chapters, first_before.chapters);
    assert_eq!(versions[0].people, json!([]));
    let source_id = second_before.media_sources[0]["Id"].as_str().unwrap();
    let selected = items::get_by_entity_media_source_id(
        &pool,
        first_before.entity_id,
        source_id,
        items::MediaItemFields::PLAYBACK,
    )
    .await
    .expect("Alternate source lookup must execute valid SQL")
    .expect("Alternate source must select its physical version");
    assert_eq!(selected.id, second_id);
    assert!(selected.is_playable());
    assert_eq!(first_before.presentation_id, second_before.presentation_id);
    assert_ne!(first_before.entity_id, third_before.entity_id);
    assert_ne!(first_before.presentation_id, third_before.presentation_id);

    let update = || MediaItemUpdate {
        name: Some("Train to Busan".into()),
        provider_ids: Some(json!({ "Tmdb": "146" , "Imdb": "tt5700672" })),
        ..Default::default()
    };
    // Identify the separate directory first, then concurrently identify the
    // already multi-version source group. This exercises entity-wide merging.
    items::update_metadata(&pool, third_id, &update())
        .await
        .expect("Cannot identify third version");
    let first_update = update();
    let second_update = update();
    let (first_result, second_result) = tokio::join!(
        items::update_metadata(&pool, first_id, &first_update),
        items::update_metadata(&pool, second_id, &second_update),
    );
    first_result.expect("Cannot identify first version");
    second_result.expect("Cannot identify second version");

    let first = items::get_by_id(&pool, first_id)
        .await
        .expect("Cannot load first version")
        .expect("First version disappeared");
    let second = items::get_by_id(&pool, second_id)
        .await
        .expect("Cannot load second version")
        .expect("Second version disappeared");
    let third = items::get_by_id(&pool, third_id)
        .await
        .expect("Cannot load third version")
        .expect("Third version disappeared");
    assert_eq!(first.entity_id, second.entity_id);
    assert_eq!(first.entity_id, third.entity_id);
    assert_eq!(first.presentation_id, second.presentation_id);
    assert_ne!(first.presentation_id, third.presentation_id);
    assert_eq!(first.name, "Train to Busan");
    assert_eq!(second.name, "Train to Busan");

    let entity_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM media_entities WHERE library_id = $1")
            .bind(library_id)
            .fetch_one(&pool)
            .await
            .expect("Cannot count media entities");
    let version_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM media_versions WHERE library_id = $1")
            .bind(library_id)
            .fetch_one(&pool)
            .await
            .expect("Cannot count media versions");
    let presentation_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM media_presentations WHERE library_id = $1")
            .bind(library_id)
            .fetch_one(&pool)
            .await
            .expect("Cannot count media presentations");
    let provider_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM media_entity_provider_ids WHERE entity_id = $1")
            .bind(first.entity_id)
            .fetch_one(&pool)
            .await
            .expect("Cannot count provider identifiers");
    assert_eq!(entity_count, 1);
    assert_eq!(version_count, 3);
    assert_eq!(presentation_count, 2);
    assert_eq!(provider_count, 2);

    let collapsed = items::query_items(
        &pool,
        &items::ItemQuery {
            library_id: Some(library_id),
            item_type: Some("Movie".into()),
            collapse_media_versions: true,
            limit: Some(20),
            ..Default::default()
        },
    )
    .await
    .expect("Cannot query movie presentations");
    assert_eq!(collapsed.total_count, 1);
    assert_eq!(collapsed.items.len(), 1);

    let (all_versions, _) = items::playback_versions(&pool, first.clone())
        .await
        .expect("Cannot load entity playback versions");
    let first_presentation: Vec<_> = all_versions
        .iter()
        .filter(|row| row.presentation_id == first.presentation_id)
        .collect();
    let third_presentation: Vec<_> = all_versions
        .iter()
        .filter(|row| row.presentation_id == third.presentation_id)
        .collect();
    assert_eq!(first_presentation.len(), 2);
    assert_eq!(third_presentation.len(), 1);

    // Verify the Emby-facing contract as well as the DAO: browse returns one
    // canonical item, while detail and PlaybackInfo retain every selectable
    // physical version, including versions stored in another directory.
    let api_key = format!("canonical-versions-{library_id}");
    sqlx::query("INSERT INTO api_keys (key, name) VALUES ($1, $2)")
        .bind(&api_key)
        .bind("Canonical versions integration test")
        .execute(&pool)
        .await
        .expect("Cannot create integration-test API key");
    let library_public_id = library_id;
    let app = TestApp::spawn().await;
    let nil_user = Uuid::nil();

    let browse: serde_json::Value = app
        .get_auth(
            &format!(
                "/Users/{nil_user}/Items?ParentId={library_public_id}&Recursive=true&IncludeItemTypes=Movie"
            ),
            &api_key,
        )
        .send()
        .await
        .expect("Movie browse request failed")
        .error_for_status()
        .expect("Movie browse returned an error")
        .json()
        .await
        .expect("Movie browse returned invalid JSON");
    assert_eq!(browse["TotalRecordCount"], 1);
    let item_id = browse["Items"][0]["Id"]
        .as_str()
        .expect("Browse item has no Id");

    let search: serde_json::Value = app
        .get_auth(
            &format!(
                "/Items?UserId={nil_user}&SearchTerm=Train%20to%20Busan&Recursive=true&IncludeItemTypes=Movie"
            ),
            &api_key,
        )
        .send()
        .await
        .expect("Movie search request failed")
        .error_for_status()
        .expect("Movie search returned an error")
        .json()
        .await
        .expect("Movie search returned invalid JSON");
    assert_eq!(search["TotalRecordCount"], 1);
    assert_eq!(search["Items"].as_array().map(Vec::len), Some(1));
    assert_eq!(search["Items"][0]["Id"], item_id);

    let detail: serde_json::Value = app
        .get_auth(&format!("/Users/{nil_user}/Items/{item_id}"), &api_key)
        .send()
        .await
        .expect("Movie detail request failed")
        .error_for_status()
        .expect("Movie detail returned an error")
        .json()
        .await
        .expect("Movie detail returned invalid JSON");
    assert_eq!(detail["MediaSources"].as_array().map(Vec::len), Some(3));

    let playback: serde_json::Value = app
        .get_auth(&format!("/Items/{item_id}/PlaybackInfo"), &api_key)
        .send()
        .await
        .expect("PlaybackInfo request failed")
        .error_for_status()
        .expect("PlaybackInfo returned an error")
        .json()
        .await
        .expect("PlaybackInfo returned invalid JSON");
    assert_eq!(playback["MediaSources"].as_array().map(Vec::len), Some(3));
    // Retain the singleton in Archive, split the pair in the first directory.
    // Neither directory hint may silently group files with a manual result.
    let split = app
        .post_auth(
            &format!("/Videos/{third_id}/AlternateSources/Delete"),
            &api_key,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(split.status(), 204);
    let modes: Vec<(i64, i64, String)> = sqlx::query_as(
        "SELECT p.entity_id,p.id,p.grouping_mode FROM media_presentations p
         WHERE p.library_id=$1 ORDER BY p.id",
    )
    .bind(library_id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(modes.len(), 3);
    assert!(modes.iter().all(|(_, _, mode)| mode == "manual"));
    let entity_ids = modes
        .iter()
        .map(|(id, _, _)| *id)
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(entity_ids.len(), 3);
    let kept = items::get_by_id(&pool, third_id).await.unwrap().unwrap();
    assert_eq!(kept.entity_id, third.entity_id);
    assert_eq!(kept.provider_ids["Tmdb"], "146");
    for folder in [
        "/media/Train to Busan (2016)",
        "/media/Archive/Train to Busan (2016)",
    ] {
        let path = format!("{folder}/Train to Busan 720p.mkv");
        let id = items::insert(&pool, &make_version("Train to Busan 720p", &path, folder))
            .await
            .unwrap();
        let row = items::get_by_id(&pool, id).await.unwrap().unwrap();
        assert!(!entity_ids.contains(&row.entity_id));
    }

    sqlx::query("DELETE FROM api_keys WHERE key = $1")
        .bind(&api_key)
        .execute(&pool)
        .await
        .expect("Cannot remove integration-test API key");

    sqlx::query("DELETE FROM libraries WHERE id = $1")
        .bind(library_id)
        .execute(&pool)
        .await
        .expect("Cannot remove test library");
}

#[tokio::test]
#[ignore = "requires PostgreSQL (run with --include-ignored)"]
async fn episode_versions_are_one_item_with_all_playable_sources() {
    let pool = test_pool().await;

    let suffix = Uuid::new_v4().simple().to_string();
    let library_id: i64 = sqlx::query_scalar(
        "INSERT INTO libraries (name, type) VALUES ($1, 'tvshows') RETURNING id",
    )
    .bind(format!("Versioned episode {suffix}"))
    .fetch_one(&pool)
    .await
    .expect("Cannot create test library");
    let series_id = items::insert(
        &pool,
        &synthetic_hierarchy_version(library_id, "Versioned Series", "Series", None, None),
    )
    .await
    .expect("Cannot create test series");
    let season_id = items::insert(
        &pool,
        &synthetic_hierarchy_version(
            library_id,
            "Season 1",
            "Season",
            Some(series_id),
            Some(series_id),
        ),
    )
    .await
    .expect("Cannot create test season");

    let first_id = items::insert(
        &pool,
        &episode_version(
            library_id,
            series_id,
            season_id,
            "Pilot 1080p",
            "/media/Versioned Series/Season 1/Pilot 1080p.mkv",
        ),
    )
    .await
    .expect("Cannot create first episode version");
    let second_id = items::insert(
        &pool,
        &episode_version(
            library_id,
            series_id,
            season_id,
            "Pilot 2160p",
            "/archive/Versioned Series/Season 1/Pilot 2160p.mkv",
        ),
    )
    .await
    .expect("Cannot create second episode version");
    let update = || MediaItemUpdate {
        name: Some("Pilot".into()),
        provider_ids: Some(json!({ "Tmdb": "900001", "Tvdb": "800001" })),
        index_number: Some(1),
        parent_index_number: Some(1),
        ..Default::default()
    };
    items::update_metadata(&pool, first_id, &update())
        .await
        .expect("Cannot identify first episode version");
    items::update_metadata(&pool, second_id, &update())
        .await
        .expect("Cannot identify second episode version");

    let first = items::get_by_id(&pool, first_id)
        .await
        .expect("Cannot load first episode version")
        .expect("First episode version disappeared");
    let second = items::get_by_id(&pool, second_id)
        .await
        .expect("Cannot load second episode version")
        .expect("Second episode version disappeared");
    assert_eq!(first.entity_id, second.entity_id);
    assert_ne!(first.presentation_id, second.presentation_id);

    let collapsed = items::query_items(
        &pool,
        &items::ItemQuery {
            series_id: Some(series_id),
            item_type: Some("Episode".into()),
            collapse_media_versions: true,
            limit: Some(20),
            ..Default::default()
        },
    )
    .await
    .expect("Cannot query episode versions");
    assert_eq!(collapsed.total_count, 1);
    assert_eq!(collapsed.items.len(), 1);

    let api_key = format!("episode-versions-{library_id}");
    sqlx::query("INSERT INTO api_keys (key, name) VALUES ($1, $2)")
        .bind(&api_key)
        .bind("Episode versions integration test")
        .execute(&pool)
        .await
        .expect("Cannot create integration-test API key");
    let series_public_id = series_id;
    let app = TestApp::spawn().await;
    let nil_user = Uuid::nil();
    let episodes: serde_json::Value = app
        .get_auth(
            &format!("/Shows/{series_public_id}/Episodes?UserId={nil_user}"),
            &api_key,
        )
        .send()
        .await
        .expect("Episode browse request failed")
        .error_for_status()
        .expect("Episode browse returned an error")
        .json()
        .await
        .expect("Episode browse returned invalid JSON");
    assert_eq!(episodes["TotalRecordCount"], 1);
    let item_id = episodes["Items"][0]["Id"]
        .as_str()
        .expect("Episode browse item has no Id");

    let detail: serde_json::Value = app
        .get_auth(&format!("/Users/{nil_user}/Items/{item_id}"), &api_key)
        .send()
        .await
        .expect("Episode detail request failed")
        .error_for_status()
        .expect("Episode detail returned an error")
        .json()
        .await
        .expect("Episode detail returned invalid JSON");
    assert_eq!(detail["MediaSources"].as_array().map(Vec::len), Some(2));

    let playback: serde_json::Value = app
        .get_auth(&format!("/Items/{item_id}/PlaybackInfo"), &api_key)
        .send()
        .await
        .expect("Episode PlaybackInfo request failed")
        .error_for_status()
        .expect("Episode PlaybackInfo returned an error")
        .json()
        .await
        .expect("Episode PlaybackInfo returned invalid JSON");
    assert_eq!(playback["MediaSources"].as_array().map(Vec::len), Some(2));

    sqlx::query("DELETE FROM api_keys WHERE key = $1")
        .bind(&api_key)
        .execute(&pool)
        .await
        .expect("Cannot remove integration-test API key");
    sqlx::query("DELETE FROM libraries WHERE id = $1")
        .bind(library_id)
        .execute(&pool)
        .await
        .expect("Cannot remove test library");
}

#[tokio::test]
#[ignore = "requires PostgreSQL (run with --include-ignored)"]
async fn seaorm_version_locks_mixed_mode_and_presentation_split_preserve_primary_version()
-> Result<(), Box<dyn std::error::Error>> {
    let pool = test_pool().await;
    let suffix = Uuid::new_v4();
    let library = sqlx::query_scalar(
        "INSERT INTO libraries (name, type) VALUES ($1, 'tvshows') RETURNING id",
    )
    .bind(format!("Concurrent episode split {suffix}"))
    .fetch_one(&pool)
    .await?;
    let series = items::insert(
        &pool,
        &synthetic_hierarchy_version(library, "Series", "Series", None, None),
    )
    .await?;
    let season = items::insert(
        &pool,
        &synthetic_hierarchy_version(library, "Season", "Season", Some(series), Some(series)),
    )
    .await?;
    let episode = |name: &str| {
        episode_version(
            library,
            series,
            season,
            name,
            &format!("/media/{suffix}/{name}.mkv"),
        )
    };
    let mut first_ep = episode("first");
    first_ep.extra_data = json!({});
    let first = items::insert(&pool, &first_ep).await?;
    let mut alternate = episode("alternate");
    alternate.run_time_ticks = Some(900_000);
    let second = items::insert(&pool, &alternate).await?;

    let state = async |id: i64| {
        sqlx::query_as::<_, (i64, i64, i64, i32, Option<String>)>(
            "SELECT v.entity_id, v.presentation_id, e.primary_version_id, e.index_number, p.grouping_mode
             FROM media_versions v JOIN media_entities e ON e.id = v.entity_id
             JOIN media_presentations p ON p.id=v.presentation_id WHERE v.id = $1",
        )
        .bind(id)
        .fetch_one(&pool)
        .await
    };
    // The version with a known runtime wins even when it has the higher ID.
    let merge = async || -> Result<_, Box<dyn std::error::Error>> {
        assert!(matches!(
            items::merge_versions_into_primary(&pool, first, &[second]).await?,
            items::MergeVersionsResult::Merged(_)
        ));
        let merged = state(first).await?;
        assert_eq!(merged, state(second).await?);
        assert_eq!(merged.2, second);
        assert_eq!(merged.4.as_deref(), Some("manual"));
        Ok(merged)
    };
    let original = merge().await?;

    // Both edits need shared FK locks on the series and season, and exclusive
    // locks on the episode siblings. Only the second edit changes identity.
    let edit = async |path: String, index| -> emby_db::DbResult<items::EpisodeStructureUpdate> {
        let mut scanned = items::get_scanner_items_by_paths(&pool, library, &[path])
            .await?
            .pop()
            .unwrap();
        Ok(scanned
            .apply_scan(
                &pool,
                items::ScanUpdate {
                    episode: Some(items::ScannedEpisode {
                        series_id: series,
                        season_id: season,
                        index_number: Some(index),
                        index_number_end: None,
                        parent_index_number: Some(1),
                        managed_extra_patch: json!({"SeriesName": "Renamed series"}),
                    }),
                    ..Default::default()
                },
            )
            .await?
            .unwrap()
            .episode)
    };
    let (labels, split) = tokio::try_join!(
        edit(format!("/media/{suffix}/first.mkv"), 1),
        edit(format!("/media/{suffix}/alternate.mkv"), 2),
    )?;
    assert_eq!(labels, items::EpisodeStructureUpdate::LabelsOnly);
    assert_eq!(split, items::EpisodeStructureUpdate::IdentityReset);

    let (entity, presentation, primary, index, group) = state(first).await?;
    assert_eq!((entity, presentation), (original.0, original.1));
    assert_eq!((primary, index), (first, 1));
    assert_eq!(group, original.4);
    let (new_entity, singleton, primary, index, group) = state(second).await?;
    assert_ne!(new_entity, entity);
    assert_ne!(singleton, presentation);
    assert_eq!((primary, index, group), (second, 2, Some("manual".into())));

    assert_eq!(merge().await?, original);

    // Change only the presentation while the hierarchy edit waits. Both
    // sibling IDs and the entity stay fixed, so checking those alone would
    // detach from the stale presentation or fail the split.
    let mut barrier = pool.begin().await?;
    let pid =
        sqlx::query_scalar("SELECT pg_backend_pid() FROM media_entities WHERE id=$1 FOR UPDATE")
            .bind(original.0)
            .fetch_one(&mut *barrier)
            .await?;
    let (edited, moved) = tokio::join!(edit(format!("/media/{suffix}/first.mkv"), 3), async {
        let (_, query) = crate::common::wait_for_blocked_query(&mut barrier, pid).await?;
        assert!(
            query.contains("media_entities") && query.contains("FOR UPDATE"),
            "{query}"
        );
        let singleton: i64 = sqlx::query_scalar(
            "INSERT INTO media_presentations (entity_id, library_id) VALUES ($1,$2) RETURNING id",
        )
        .bind(original.0)
        .bind(library)
        .fetch_one(&mut *barrier)
        .await?;
        sqlx::query("UPDATE media_versions SET presentation_id=$1 WHERE id=$2")
            .bind(singleton)
            .bind(first)
            .execute(&mut *barrier)
            .await?;
        barrier.commit().await?;
        anyhow::Ok(singleton)
    });
    let singleton = moved?;
    assert_eq!(edited?, items::EpisodeStructureUpdate::IdentityReset);
    let (detached, presentation, primary, index, group) = state(first).await?;
    assert_ne!(detached, original.0);
    assert_eq!(
        (presentation, primary, index, group),
        (singleton, first, 3, Some("auto".into()))
    );
    assert_eq!(state(second).await?, original);
    sqlx::query("DELETE FROM libraries WHERE id = $1")
        .bind(library)
        .execute(&pool)
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL (run with --include-ignored)"]
async fn conflicting_source_group_identity_splits_the_current_version() {
    let pool = test_pool().await;

    let suffix = Uuid::new_v4().simple().to_string();
    let library_id: i64 =
        sqlx::query_scalar("INSERT INTO libraries (name, type) VALUES ($1, 'movies') RETURNING id")
            .bind(format!("Split conflicting source group {suffix}"))
            .fetch_one(&pool)
            .await
            .expect("Cannot create test library");

    let source_group = "/media/Conflict Package (2020)";
    let first_id = items::insert(
        &pool,
        &movie_version(
            library_id,
            "Conflict package part one",
            "/media/Conflict Package (2020)/part-one.mkv",
            source_group,
        ),
    )
    .await
    .expect("Cannot create first version");
    let second_id = items::insert(
        &pool,
        &movie_version(
            library_id,
            "Conflict package part two",
            "/media/Conflict Package (2020)/part-two.mkv",
            source_group,
        ),
    )
    .await
    .expect("Cannot create second version");

    items::update_metadata(&pool, first_id, &tmdb_update("Movie One", "100001"))
        .await
        .expect("Cannot identify first version");
    items::update_metadata(&pool, second_id, &tmdb_update("Movie Two", "200002"))
        .await
        .expect("Cannot split and identify second version");

    let first = items::get_by_id(&pool, first_id)
        .await
        .expect("Cannot load first version")
        .expect("First version disappeared");
    let second = items::get_by_id(&pool, second_id)
        .await
        .expect("Cannot load second version")
        .expect("Second version disappeared");
    assert_ne!(first.entity_id, second.entity_id);
    assert_ne!(first.presentation_id, second.presentation_id);
    assert_eq!(first.name, "Movie One");
    assert_eq!(second.name, "Movie Two");

    let first_tmdb: String = sqlx::query_scalar(
        "SELECT external_id FROM media_entity_provider_ids WHERE entity_id = $1 AND provider = 'tmdb'",
    )
    .bind(first.entity_id)
    .fetch_one(&pool)
    .await
    .expect("Cannot load first provider identity");
    let second_tmdb: String = sqlx::query_scalar(
        "SELECT external_id FROM media_entity_provider_ids WHERE entity_id = $1 AND provider = 'tmdb'",
    )
    .bind(second.entity_id)
    .fetch_one(&pool)
    .await
    .expect("Cannot load second provider identity");
    assert_eq!(first_tmdb, "100001");
    assert_eq!(second_tmdb, "200002");

    let second_source_group: Option<String> =
        sqlx::query_scalar("SELECT p.source_group FROM media_versions v JOIN media_presentations p ON p.id=v.presentation_id WHERE v.id = $1")
            .bind(second_id)
            .fetch_one(&pool)
            .await
            .expect("Cannot load detached source group");
    assert_eq!(second_source_group.as_deref(), Some(source_group));

    sqlx::query("DELETE FROM libraries WHERE id = $1")
        .bind(library_id)
        .execute(&pool)
        .await
        .expect("Cannot remove test library");
}

#[tokio::test]
#[ignore = "requires PostgreSQL (run with --include-ignored)"]
async fn single_version_conflicting_identity_replaces_only_its_presentation() {
    let pool = test_pool().await;

    let suffix = Uuid::new_v4().simple().to_string();
    let library_id: i64 =
        sqlx::query_scalar("INSERT INTO libraries (name, type) VALUES ($1, 'movies') RETURNING id")
            .bind(format!("Single-version conflict {suffix}"))
            .fetch_one(&pool)
            .await
            .expect("Cannot create test library");

    let item_id = items::insert(
        &pool,
        &movie_version(
            library_id,
            "Single version",
            "/media/Single Version (2023)/movie.mkv",
            "/media/Single Version (2023)",
        ),
    )
    .await
    .expect("Cannot create single version");
    items::update_metadata(&pool, item_id, &tmdb_update("Original Movie", "700007"))
        .await
        .expect("Cannot identify single version");

    items::update_metadata(&pool, item_id, &tmdb_update("Corrected Movie", "800008"))
        .await
        .expect("A corrected identity must replace only this presentation");

    let item = items::get_by_id(&pool, item_id)
        .await
        .expect("Cannot load single version")
        .expect("Single version disappeared");
    assert_eq!(item.name, "Corrected Movie");
    let tmdb: String = sqlx::query_scalar(
        "SELECT external_id FROM media_entity_provider_ids WHERE entity_id = $1 AND provider = 'tmdb'",
    )
    .bind(item.entity_id)
    .fetch_one(&pool)
    .await
    .expect("Cannot load retained provider identity");
    assert_eq!(tmdb, "800008");

    let entity_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM media_entities WHERE library_id = $1")
            .bind(library_id)
            .fetch_one(&pool)
            .await
            .expect("Cannot count media entities");
    assert_eq!(entity_count, 1);

    sqlx::query("DELETE FROM libraries WHERE id = $1")
        .bind(library_id)
        .execute(&pool)
        .await
        .expect("Cannot remove test library");
}

#[tokio::test]
#[ignore = "requires PostgreSQL (run with --include-ignored)"]
async fn lower_priority_shared_imdb_does_not_merge_distinct_tmdb_items() {
    let pool = test_pool().await;

    let suffix = Uuid::new_v4().simple().to_string();
    let library_id: i64 =
        sqlx::query_scalar("INSERT INTO libraries (name, type) VALUES ($1, 'movies') RETURNING id")
            .bind(format!("Mixed provider conflict {suffix}"))
            .fetch_one(&pool)
            .await
            .expect("Cannot create test library");

    let source_group = "/media/Mixed Provider Package (2022)";
    let first_id = items::insert(
        &pool,
        &movie_version(
            library_id,
            "Mixed package first",
            "/media/Mixed Provider Package (2022)/first.mkv",
            source_group,
        ),
    )
    .await
    .expect("Cannot create first version");
    let second_id = items::insert(
        &pool,
        &movie_version(
            library_id,
            "Mixed package second",
            "/media/Mixed Provider Package (2022)/second.mkv",
            source_group,
        ),
    )
    .await
    .expect("Cannot create second version");

    let first_update = MediaItemUpdate {
        name: Some("Original Movie".into()),
        provider_ids: Some(json!({ "Tmdb": "500005", "Imdb": "tt-shared" })),
        ..Default::default()
    };
    items::update_metadata(&pool, first_id, &first_update)
        .await
        .expect("Cannot identify first version");
    let conflicting_update = MediaItemUpdate {
        name: Some("Conflicting Movie".into()),
        provider_ids: Some(json!({ "Tmdb": "600006", "Imdb": "tt-shared" })),
        ..Default::default()
    };
    items::update_metadata(&pool, second_id, &conflicting_update)
        .await
        .expect("A shared lower-priority IMDb ID must not block the distinct TMDB item");

    let first = items::get_by_id(&pool, first_id)
        .await
        .expect("Cannot load first version")
        .expect("First version disappeared");
    let second = items::get_by_id(&pool, second_id)
        .await
        .expect("Cannot load second version")
        .expect("Second version disappeared");
    assert_ne!(first.entity_id, second.entity_id);
    assert_eq!(first.name, "Original Movie");
    assert_eq!(second.name, "Conflicting Movie");

    let second_provider_ids: serde_json::Value =
        sqlx::query_scalar("SELECT provider_ids FROM catalog_entries WHERE id = $1")
            .bind(second.entity_id)
            .fetch_one(&pool)
            .await
            .expect("Cannot load second item provider IDs");
    assert_eq!(second_provider_ids["Tmdb"], "600006");
    assert!(second_provider_ids.get("Imdb").is_none());

    let second_tmdb: String = sqlx::query_scalar(
        "SELECT external_id FROM media_entity_provider_ids WHERE entity_id = $1 AND provider = 'tmdb'",
    )
    .bind(second.entity_id)
    .fetch_one(&pool)
    .await
    .expect("Cannot load second normalized TMDB ID");
    assert_eq!(second_tmdb, "600006");
    let normalized_imdb_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM media_entity_provider_ids WHERE library_id = $1 AND media_type = 'Movie' AND provider = 'imdb' AND external_id = 'tt-shared'",
    )
    .bind(library_id)
    .fetch_one(&pool)
    .await
    .expect("Cannot count shared IMDb identity");
    assert_eq!(normalized_imdb_count, 1);

    let second_source_group: Option<String> =
        sqlx::query_scalar("SELECT p.source_group FROM media_versions v JOIN media_presentations p ON p.id=v.presentation_id WHERE v.id = $1")
            .bind(second_id)
            .fetch_one(&pool)
            .await
            .expect("Cannot load retained source group");
    assert_eq!(second_source_group.as_deref(), Some(source_group));

    sqlx::query("DELETE FROM libraries WHERE id = $1")
        .bind(library_id)
        .execute(&pool)
        .await
        .expect("Cannot remove test library");
}

#[tokio::test]
#[ignore = "requires PostgreSQL (run with --include-ignored)"]
async fn lower_priority_imdb_conflict_does_not_detach_matching_tmdb_version() {
    let pool = test_pool().await;

    let suffix = Uuid::new_v4().simple().to_string();
    let library_id: i64 =
        sqlx::query_scalar("INSERT INTO libraries (name, type) VALUES ($1, 'movies') RETURNING id")
            .bind(format!("Lower-priority conflict {suffix}"))
            .fetch_one(&pool)
            .await
            .expect("Cannot create test library");

    let item_id = items::insert(
        &pool,
        &movie_version(
            library_id,
            "Stable movie",
            "/media/Stable Movie (2024)/movie.mkv",
            "/media/Stable Movie (2024)",
        ),
    )
    .await
    .expect("Cannot create test item");
    let first_update = MediaItemUpdate {
        provider_ids: Some(json!({ "Tmdb": "700007", "Imdb": "tt-old" })),
        ..Default::default()
    };
    items::update_metadata(&pool, item_id, &first_update)
        .await
        .expect("Cannot identify test item");

    let original = items::get_by_id(&pool, item_id)
        .await
        .expect("Cannot load test item")
        .expect("Test item disappeared");
    let second_update = MediaItemUpdate {
        provider_ids: Some(json!({ "Tmdb": "700007", "Imdb": "tt-new" })),
        ..Default::default()
    };
    items::update_metadata(&pool, item_id, &second_update)
        .await
        .expect("A lower-priority conflict must not detach a matching TMDB item");
    let updated = items::get_by_id(&pool, item_id)
        .await
        .expect("Cannot reload test item")
        .expect("Test item disappeared after update");
    assert_eq!(updated.entity_id, original.entity_id);
    assert_eq!(updated.presentation_id, original.presentation_id);
    assert_eq!(updated.provider_ids["Tmdb"], "700007");
    assert_eq!(updated.provider_ids["Imdb"], "tt-old");

    sqlx::query("DELETE FROM libraries WHERE id = $1")
        .bind(library_id)
        .execute(&pool)
        .await
        .expect("Cannot remove test library");
}

#[tokio::test]
#[ignore = "requires PostgreSQL (run with --include-ignored)"]
async fn different_source_group_identities_serialize_without_deadlock() {
    let pool = test_pool().await;

    let suffix = Uuid::new_v4().simple().to_string();
    let library_id: i64 =
        sqlx::query_scalar("INSERT INTO libraries (name, type) VALUES ($1, 'movies') RETURNING id")
            .bind(format!("Concurrent source group {suffix}"))
            .fetch_one(&pool)
            .await
            .expect("Cannot create test library");

    let target_id = items::insert(
        &pool,
        &movie_version(
            library_id,
            "Canonical target",
            "/archive/Canonical Target (2021)/target.mkv",
            "/archive/Canonical Target (2021)",
        ),
    )
    .await
    .expect("Cannot create canonical target");
    items::update_metadata(&pool, target_id, &tmdb_update("Canonical Movie", "300003"))
        .await
        .expect("Cannot identify canonical target");

    let source_group = "/media/Concurrent Package (2021)";
    let first_id = items::insert(
        &pool,
        &movie_version(
            library_id,
            "Concurrent package first",
            "/media/Concurrent Package (2021)/first.mkv",
            source_group,
        ),
    )
    .await
    .expect("Cannot create first concurrent version");
    let second_id = items::insert(
        &pool,
        &movie_version(
            library_id,
            "Concurrent package second",
            "/media/Concurrent Package (2021)/second.mkv",
            source_group,
        ),
    )
    .await
    .expect("Cannot create second concurrent version");

    let barrier = Arc::new(tokio::sync::Barrier::new(3));
    let first_pool = pool.clone();
    let first_barrier = Arc::clone(&barrier);
    let first_task = tokio::spawn(async move {
        first_barrier.wait().await;
        items::update_metadata(
            &first_pool,
            first_id,
            &tmdb_update("Canonical Movie", "300003"),
        )
        .await
    });
    let second_pool = pool.clone();
    let second_barrier = Arc::clone(&barrier);
    let second_task = tokio::spawn(async move {
        second_barrier.wait().await;
        items::update_metadata(
            &second_pool,
            second_id,
            &tmdb_update("Other Movie", "400004"),
        )
        .await
    });
    barrier.wait().await;

    let (first_result, second_result) = tokio::join!(first_task, second_task);
    first_result
        .expect("First concurrent task panicked")
        .expect("Cannot identify first concurrent version");
    second_result
        .expect("Second concurrent task panicked")
        .expect("Cannot identify second concurrent version");

    let target = items::get_by_id(&pool, target_id)
        .await
        .expect("Cannot load canonical target")
        .expect("Canonical target disappeared");
    let first = items::get_by_id(&pool, first_id)
        .await
        .expect("Cannot load first concurrent version")
        .expect("First concurrent version disappeared");
    let second = items::get_by_id(&pool, second_id)
        .await
        .expect("Cannot load second concurrent version")
        .expect("Second concurrent version disappeared");
    assert_eq!(first.entity_id, target.entity_id);
    assert_ne!(second.entity_id, target.entity_id);
    assert_eq!(first.name, "Canonical Movie");
    assert_eq!(second.name, "Other Movie");

    let entity_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM media_entities WHERE library_id = $1")
            .bind(library_id)
            .fetch_one(&pool)
            .await
            .expect("Cannot count media entities");
    assert_eq!(entity_count, 2);

    sqlx::query("DELETE FROM libraries WHERE id = $1")
        .bind(library_id)
        .execute(&pool)
        .await
        .expect("Cannot remove test library");
}

#[tokio::test]
#[ignore = "requires PostgreSQL (run with --include-ignored)"]
async fn concurrent_insert_metadata_delete_reset_and_count_refresh_do_not_deadlock() {
    let pool = test_pool_with_size(12).await;

    let suffix = Uuid::new_v4().simple().to_string();
    let library_id: i64 =
        sqlx::query_scalar("INSERT INTO libraries (name, type) VALUES ($1, 'movies') RETURNING id")
            .bind(format!("Deadlock stress {suffix}"))
            .fetch_one(&pool)
            .await
            .expect("Cannot create test library");

    for round in 0..8usize {
        let group_a = format!("movie:stress-a-{round}");
        let group_b = format!("movie:stress-b-{round}");
        let tmdb_id = format!("9900{round}");

        let a1 = items::insert(
            &pool,
            &movie_version(
                library_id,
                "Stress Movie",
                &format!("/media/stress/{round}/a1.mkv"),
                &group_a,
            ),
        )
        .await
        .expect("Cannot insert a1");
        let a2 = items::insert(
            &pool,
            &movie_version(
                library_id,
                "Stress Movie",
                &format!("/media/stress/{round}/a2.mkv"),
                &group_a,
            ),
        )
        .await
        .expect("Cannot insert a2");
        let b1 = items::insert(
            &pool,
            &movie_version(
                library_id,
                "Stress Movie",
                &format!("/media/stress/{round}/b1.mkv"),
                &group_b,
            ),
        )
        .await
        .expect("Cannot insert b1");

        let barrier = Arc::new(tokio::sync::Barrier::new(6));

        // 1. Insert a new version into group_a while group_a is being scraped.
        let p1 = pool.clone();
        let b_1 = Arc::clone(&barrier);
        let insert_group = group_a.clone();
        let t_insert = tokio::spawn(async move {
            b_1.wait().await;
            items::insert(
                &p1,
                &movie_version(
                    library_id,
                    "Stress Movie",
                    &format!("/media/stress/{round}/a3.mkv"),
                    &insert_group,
                ),
            )
            .await
            .map(|_| ())
        });

        // 2. Scrape a1 -> overlapping TMDB ID.
        let p2 = pool.clone();
        let b_2 = Arc::clone(&barrier);
        let tmdb_a = tmdb_id.clone();
        let t_meta_a = tokio::spawn(async move {
            b_2.wait().await;
            items::update_metadata(&p2, a1, &tmdb_update("Stress Movie", &tmdb_a))
                .await
                .map(|_| ())
        });

        // 3. Concurrently scrape b1 -> SAME overlapping TMDB ID (triggers entity merge).
        let p3 = pool.clone();
        let b_3 = Arc::clone(&barrier);
        let tmdb_b = tmdb_id.clone();
        let t_meta_b = tokio::spawn(async move {
            b_3.wait().await;
            items::update_metadata(&p3, b1, &tmdb_update("Stress Movie", &tmdb_b))
                .await
                .map(|_| ())
        });

        // 4. Concurrently delete sibling a2 from group_a.
        let p4 = pool.clone();
        let b_4 = Arc::clone(&barrier);
        let t_delete = tokio::spawn(async move {
            b_4.wait().await;
            items::delete_many(&p4, &[a2]).await.map(|_| ())
        });

        // 5 & 6. Live counts must remain readable during writes.
        let p5 = pool.clone();
        let b_5 = Arc::clone(&barrier);
        let t_count_1 = tokio::spawn(async move {
            b_5.wait().await;
            items::count_by_type_for_user_in_libraries_with_policy(
                &p5,
                Some(library_id),
                None,
                None,
                None,
                Default::default(),
            )
            .await
            .map(|_| ())
        });

        let p6 = pool.clone();
        let b_6 = Arc::clone(&barrier);
        let t_count_2 = tokio::spawn(async move {
            b_6.wait().await;
            items::count_by_type_for_user_in_libraries_with_policy(
                &p6,
                Some(library_id),
                None,
                None,
                None,
                Default::default(),
            )
            .await
            .map(|_| ())
        });

        let (r1, r2, r3, r4, r5, r6) =
            tokio::join!(t_insert, t_meta_a, t_meta_b, t_delete, t_count_1, t_count_2);
        for (label, res) in [
            ("insert", r1),
            ("meta_a", r2),
            ("meta_b", r3),
            ("delete_a2", r4),
            ("count_1", r5),
            ("count_2", r6),
        ] {
            res.unwrap_or_else(|e| panic!("round {round} {label} panicked: {e}"))
                .unwrap_or_else(|e| panic!("round {round} {label} failed: {e}"));
        }

        // Also stress concurrent metadata resets on remaining live versions.
        let b_reset = Arc::new(tokio::sync::Barrier::new(2));
        let pr1 = pool.clone();
        let br1 = Arc::clone(&b_reset);
        let tr1 = tokio::spawn(async move {
            br1.wait().await;
            items::reset_metadata_fields_for_versions(&pr1, &[a1]).await
        });
        let pr2 = pool.clone();
        let br2 = Arc::clone(&b_reset);
        let tr2 = tokio::spawn(async move {
            br2.wait().await;
            items::reset_metadata_fields_for_versions(&pr2, &[b1]).await
        });
        let (rr1, rr2) = tokio::join!(tr1, tr2);
        rr1.expect("reset a1 panicked").expect("reset a1 failed");
        rr2.expect("reset b1 panicked").expect("reset b1 failed");
    }

    sqlx::query("DELETE FROM libraries WHERE id = $1")
        .bind(library_id)
        .execute(&pool)
        .await
        .expect("Cannot remove test library");
}

#[tokio::test]
#[ignore = "requires PostgreSQL (run with --include-ignored)"]
async fn manual_version_merge_validates_inside_transaction_and_reclaims_orphan_entity() {
    let pool = test_pool().await;

    let suffix = Uuid::new_v4().simple().to_string();
    let library_id: i64 =
        sqlx::query_scalar("INSERT INTO libraries (name, type) VALUES ($1, 'movies') RETURNING id")
            .bind(format!("Merge test {suffix}"))
            .fetch_one(&pool)
            .await
            .expect("Cannot create test library");

    let first_id = items::insert(
        &pool,
        &movie_version(library_id, "Merge A", "/media/merge/a.mkv", "movie:merge-a"),
    )
    .await
    .expect("Cannot insert first movie");
    let second_id = items::insert(
        &pool,
        &movie_version(library_id, "Merge B", "/media/merge/b.mkv", "movie:merge-b"),
    )
    .await
    .expect("Cannot insert second movie");
    let second_before = items::get_by_id(&pool, second_id).await.unwrap().unwrap();

    let outcome = items::merge_versions_into_primary(&pool, first_id, &[second_id])
        .await
        .expect("Cannot merge movie versions");
    assert!(matches!(outcome, items::MergeVersionsResult::Merged(_)));

    let first_after = items::get_by_id(&pool, first_id).await.unwrap().unwrap();
    let second_after = items::get_by_id(&pool, second_id).await.unwrap().unwrap();
    assert_eq!(first_after.entity_id, second_after.entity_id);
    assert_eq!(first_after.presentation_id, second_after.presentation_id);

    let old_entity_exists: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM media_entities WHERE id = $1)")
            .bind(second_before.entity_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(!old_entity_exists);

    let missing_outcome = items::merge_versions_into_primary(&pool, first_id, &[999_999_999])
        .await
        .expect("Missing merge should return structured outcome");
    assert!(matches!(
        missing_outcome,
        items::MergeVersionsResult::MissingItem(_)
    ));

    sqlx::query("DELETE FROM libraries WHERE id = $1")
        .bind(library_id)
        .execute(&pool)
        .await
        .expect("Cannot remove test library");
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn redirect_replans_when_a_target_version_joins_the_source() -> anyhow::Result<()> {
    use crate::common::{insert_test_library, wait_for_blocked_query};
    use emby_db::repo::scrape_tracking::{ObservedScrapeIdentity, ScrapeAttachOutcome};

    let pool = test_pool_with_size(3).await;
    let suffix = Uuid::new_v4().to_string();
    let library = insert_test_library(&pool, &format!("redirect-{suffix}"), "movies").await;
    let movie = |name: &str, group: &str| {
        movie_version(library, name, &format!("/{suffix}/{name}.mkv"), group)
    };
    // The source is first in item lock order.
    let (source, source_entity, _) =
        items::insert_with_status(&pool, &movie("source", "a")).await?;
    let moved = items::insert(
        &pool,
        &movie_version(library, "target", &format!("/{suffix}/moving.mkv"), "b"),
    )
    .await?;
    let (target, target_entity, _) =
        items::insert_with_status(&pool, &movie("target", "b")).await?;
    items::update_metadata(&pool, target, &tmdb_update("target", &suffix)).await?;
    let providers = json!({"Tmdb": suffix});
    let source_row = items::get_by_id(&pool, source).await?.unwrap();
    let observed_source = ObservedScrapeIdentity::from_row(&source_row)?;
    let mut barrier = pool.begin().await?;
    let pid =
        sqlx::query_scalar("SELECT pg_backend_pid() FROM media_entities WHERE id=$1 FOR UPDATE")
            .bind(source_entity)
            .fetch_one(&mut *barrier)
            .await?;
    let attach = || {
        items::MediaItemUpdate::attach_version_if_unchanged(
            &pool,
            &observed_source,
            target_entity,
            &providers,
            None,
        )
    };
    let (outcome, movement) = tokio::join!(attach(), async {
        let (_, query) = wait_for_blocked_query(&mut barrier, pid).await?;
        assert!(
            query.contains("media_entities") && query.contains("FOR UPDATE"),
            "{query}"
        );
        // A concurrent move changes only a sibling. The redirect must
        // refresh its plan before mutating the source and target.
        let count = sqlx::query(
            "UPDATE media_versions v SET entity_id=s.entity_id, presentation_id=s.presentation_id
               FROM media_versions s WHERE s.id=$1 AND v.id=$2 AND v.entity_id=$3",
        )
        .bind(source)
        .bind(moved)
        .bind(target_entity)
        .execute(&mut *barrier)
        .await?
        .rows_affected();
        assert_eq!(count, 1);
        barrier.commit().await?;
        anyhow::Ok(())
    });
    movement?;
    assert!(matches!(
        outcome?,
        Some(ScrapeAttachOutcome::Attached { version_id, .. }) if version_id == source
    ));
    let members: Vec<i64> =
        sqlx::query_scalar("SELECT id FROM media_versions WHERE entity_id=$1 ORDER BY id")
            .bind(target_entity)
            .fetch_all(&pool)
            .await?;
    assert_eq!(members, [source, moved, target]);
    emby_db::repo::libraries::delete(&pool, library).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn track_memory_follows_selected_file_under_a_shared_item() {
    use emby_db::repo::track_selections;
    use serde_json::Value;
    let app = TestApp::spawn().await;
    let pool = &app.state.db;
    let name = format!("tracks-{}", Uuid::new_v4());
    let library = crate::common::insert_test_library(pool, &name, "movies").await;
    let (uid, token, _) = app.create_and_login_user(pool, &name, true).await;
    let version = async |label: &str| {
        let mut item = movie_version(
            library,
            &name,
            &format!("/movies/{name}/{label}.mkv"),
            &name,
        );
        item.media_streams = json!([
            {"Type":"Video","Index":0,"Codec":"h264","Width":1280,"Height":720},
            {"Type":"Audio","Index":1,"Codec":"aac","Language":"jpn","IsDefault":true},
            {"Type":"Audio","Index":2,"Codec":"aac","Language":"eng"}
        ]);
        items::insert(pool, &item).await.unwrap()
    };
    let first = version("HD").await;
    let second = version("UHD").await;
    let info = async |payload: Value| {
        app.post_auth(&format!("/Items/{first}/PlaybackInfo"), &token)
            .json(&payload)
            .send()
            .await
            .unwrap()
    };
    let read = async || {
        info(json!({}))
            .await
            .error_for_status()
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()
    };
    let defaults = |page: &Value, id: i64| {
        let id = id.to_string();
        page["MediaSources"]
            .as_array()
            .unwrap()
            .iter()
            .find(|source| source["ItemId"] == id)
            .unwrap()["DefaultAudioStreamIndex"]
            .as_i64()
            .unwrap()
    };
    let initial = read().await;
    let old = defaults(&initial, first);
    assert_eq!(old, defaults(&initial, second));
    let chosen = if old == 1 { 2 } else { 1 };
    let source = format!("mediasource_{second}");
    let choice = json!({"MediaSourceId":source,"AudioStreamIndex":chosen,"IsPlayback":true});
    assert_eq!(info(choice).await.status(), 200);
    let selected = read().await;
    assert_eq!(defaults(&selected, first), old);
    assert_eq!(defaults(&selected, second), chosen);
    let stored = async || {
        track_selections::get_for_playback(pool, uid, &[first, second], None)
            .await
            .unwrap()
    };
    let saved = stored().await;
    assert_eq!(saved.len(), 1);
    assert_eq!(saved[0].scope_id, second);
    assert_eq!(saved[0].selection["stream_index"], chosen);

    sqlx::query("UPDATE user_track_selections SET selection=selection || '{\"unknown\":true}' WHERE user_id=$1")
        .bind(uid).execute(pool).await.unwrap();
    assert_eq!(info(json!({})).await.status(), 500);
    let start = async || {
        app.post_auth("/Sessions/Playing",&token)
        .json(&json!({"ItemId":first,"MediaSourceId":source,"AudioStreamIndex":chosen,"PlaySessionId":"track-retry"}))
        .send().await.unwrap()
    };
    assert_eq!(start().await.status(), 500);
    assert!(
        emby_db::repo::playstate::get(pool, uid, first)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        app.post_auth(&format!("/Users/{uid}/TrackSelections/ALL/Delete"), &token)
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    assert!(stored().await.is_empty());
    assert_eq!(start().await.status(), 204);
    assert_eq!(
        emby_db::repo::playstate::get(pool, uid, first)
            .await
            .unwrap()
            .unwrap()
            .play_count,
        1
    );
    let saved = stored().await;
    assert_eq!(saved.len(), 1);
    assert_eq!(saved[0].scope_id, second);
    assert_eq!(saved[0].selection["stream_index"], chosen);
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn playback_info_only_probes_the_requested_version_in_a_shared_directory()
-> anyhow::Result<()> {
    let app = TestApp::spawn().await;
    let pool = &app.state.db;
    let dir = tempfile::tempdir()?;
    let name = format!("playback-{}", Uuid::new_v4());
    let library = crate::common::insert_test_library(pool, &name, "movies").await;
    let (user, token, _) = app.create_and_login_user(pool, &name, true).await;
    let version = async |label: &str, codec: &str| -> anyhow::Result<i64> {
        let target = format!("https://127.0.0.1:1/{label}.mkv");
        let path = dir.path().join(format!("{label}.strm"));
        std::fs::write(&path, &target)?;
        std::fs::write(
            dir.path().join(format!("{label}-mediainfo.json")),
            json!({
                "MediaSources":[{"Container":"mkv","Size":512,"MediaStreams":[
                    {"Index":0,"Type":"Video","Codec":codec,"Width":1920,"Height":1080}
                ]}]
            })
            .to_string(),
        )?;
        let mut item = movie_version(library, &name, &path.to_string_lossy(), &name);
        item.container = Some("strm".into());
        item.extra_data = json!({"StrmTarget":target});
        Ok(items::insert(pool, &item).await?)
    };
    let first = version("HD", "h264").await?;
    let second = version("UHD", "hevc").await?;
    let info = format!("/Items/{first}/PlaybackInfo");
    let posted = async |source: String| -> anyhow::Result<serde_json::Value> {
        Ok(app
            .post_auth(&info, &token)
            .json(&json!({"MediaSourceId":source}))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    };
    let codec = async |id| -> anyhow::Result<Option<String>> {
        Ok(items::get_by_id(pool, id).await?.unwrap().video_codec)
    };
    let missing = posted("not-in-this-group".into()).await?;
    assert_eq!(
        missing,
        json!({"MediaSources":[],"ErrorCode":"NoCompatibleStream"})
    );
    assert_eq!(codec(first).await?, None);
    assert_eq!(codec(second).await?, None);
    let selected = posted(format!("mediasource_{second}")).await?;
    let sources = selected["MediaSources"].as_array().unwrap();
    assert_eq!(sources.len(), 1);
    assert_eq!(sources[0]["ItemId"], second.to_string());
    assert_eq!(sources[0]["MediaStreams"][0]["Codec"], "hevc");
    assert_eq!(codec(first).await?, None);
    assert_eq!(codec(second).await?.as_deref(), Some("hevc"));

    // A stale GET hint still requests the complete list of playable versions.
    let body: serde_json::Value = app
        .get_auth(&format!("{info}?MediaSourceId=stale"), &token)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(body["MediaSources"].as_array().unwrap().len(), 2);
    assert_eq!(codec(first).await?.as_deref(), Some("h264"));

    // Once a sidecar has committed, losing the requesting HTTP future while
    // the next version waits on PostgreSQL must not strand stale details.
    let third = version("BD", "h264").await?;
    let fourth = version("SD", "hevc").await?;
    let row = items::get_by_id(pool, first).await?.unwrap();
    let (versions, _) = items::playback_versions(pool, row).await?;
    assert_eq!(versions.len(), 4);
    let cache = &app.state.media_cache;
    let key = |id| format!("item-detail:{user}:{id}:default");
    let epoch = cache.user_media_read_cache_epoch(user);
    for id in [first, second, third, fourth] {
        cache.cache_item_detail_response_locally_for_user_if_current_scoped(
            key(id),
            axum::body::Bytes::from_static(b"{\"stale\":true}"),
            None,
            std::time::Duration::from_secs(120),
            epoch,
        );
        assert!(
            cache
                .cached_item_detail_response_locally(&key(id))
                .is_some()
        );
    }
    let probes = app.state.browse().probes;
    let mut barrier = pool.begin().await?;
    let pid =
        sqlx::query_scalar("SELECT pg_backend_pid() FROM media_versions WHERE id=$1 FOR UPDATE")
            .bind(fourth)
            .fetch_one(&mut *barrier)
            .await?;
    let (_, query) = tokio::select! {
        result = probes.hydrate(versions, None) => panic!("unexpected completion: {result:?}"),
        blocked = crate::common::wait_for_blocked_query(&mut barrier, pid) => blocked?,
    };
    assert!(query.contains("media_versions"), "{query}");
    assert_eq!(codec(third).await?.as_deref(), Some("h264"));
    barrier.commit().await?;
    assert!(
        app.state
            .jobs
            .wait_for_active_jobs(std::time::Duration::from_secs(15))
            .await
    );
    assert_eq!(codec(fourth).await?.as_deref(), Some("hevc"));
    for id in [first, second, third, fourth] {
        assert!(
            cache
                .cached_item_detail_response_locally(&key(id))
                .is_none()
        );
    }
    emby_db::repo::libraries::delete(pool, library).await?;
    emby_db::repo::users::delete(pool, user).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn subtitle_upload_stream_and_delete_follow_the_chosen_file() -> anyhow::Result<()> {
    use serde_json::Value;
    let app = TestApp::spawn().await;
    let pool = &app.state.db;
    let name = format!("subtitle-version-{}", Uuid::new_v4());
    let library = crate::common::insert_test_library(pool, &name, "movies").await;
    let (user, token, _) = app.create_and_login_user(pool, &name, true).await;
    let version = async |label: &str| {
        let mut item = movie_version(library, &name, &format!("/media/{name}/{label}.mkv"), &name);
        item.media_streams = json!([{"Type":"Video","Index":0,"Codec":"h264"}]);
        item.size = Some(1024);
        items::insert(pool, &item).await
    };
    let first = version("HD").await?;
    let second = version("UHD").await?;
    let source = format!("mediasource_{second}");
    let upload = format!("/Items/{first}/Subtitles?MediaSourceId={source}");
    for body in [
        json!({}),
        json!({"Data":123}),
        json!({"Data":""}),
        json!({"Data":"YQ==","Format":"zip"}),
        json!({"MediaSourceId":format!("mediasource_{first}"),"Data":"YQ=="}),
    ] {
        let response = app.post_auth(&upload, &token).json(&body).send().await?;
        assert_eq!(response.status(), 400, "{body}");
    }
    let label = async |id| -> anyhow::Result<Value> {
        Ok(items::get_by_id(pool, id).await?.unwrap().media_streams)
    };
    assert_eq!(label(second).await?.as_array().unwrap().len(), 1);
    let raw = "1\n00:00:00,000 --> 00:00:01,000\nSelected version\n";
    let request = || app.post_auth(&upload, &token).body(raw).send();
    let (a, b) = tokio::join!(request(), request());
    let mut indexes = Vec::new();
    for response in [a?, b?] {
        let result: Value = response.error_for_status()?.json().await?;
        assert_eq!(result["ItemId"], second.to_string());
        indexes.push(result["SubtitleStreamIndex"].as_i64().unwrap());
    }
    indexes.sort_unstable();
    assert_eq!(indexes, [1, 2]);
    assert_eq!(label(first).await?.as_array().unwrap().len(), 1);
    let saved = label(second).await?;
    assert_eq!(saved.as_array().unwrap().len(), 3);
    for index in indexes {
        let url = format!("/Videos/{first}/{source}/Subtitles/{index}/Stream.srt");
        let bytes = app
            .get_auth(&url, &token)
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?;
        assert!(bytes.contains("Selected version"));
        let url = format!("/Items/{first}/MediaSources/{source}/Subtitles/{index}");
        assert_eq!(app.delete_auth(&url, &token).send().await?.status(), 204);
        assert!(!tokio::fs::try_exists(saved[index as usize]["Path"].as_str().unwrap()).await?);
    }
    assert_eq!(label(first).await?, label(second).await?);
    emby_db::repo::libraries::delete(pool, library).await?;
    emby_db::repo::users::delete(pool, user).await?;
    Ok(())
}

// Prepared statement counters belong to individual PG sessions. Hold the
// sampled connections until each session in this TestApp has been read once.
async fn detail_load_counts(pool: &sqlx::PgPool, sql: &[String]) -> anyhow::Result<Vec<i64>> {
    let mut held = Vec::new();
    let mut counts = vec![0; sql.len()];
    for _ in 0..pool.options().get_max_connections() {
        let mut connection = pool.acquire().await?;
        let statements = sqlx::query_as::<_, (String, i64)>(
            "SELECT statement, custom_plans + generic_plans FROM pg_prepared_statements
             WHERE statement = ANY($1)",
        )
        .bind(sql)
        .fetch_all(&mut *connection)
        .await?;
        for (statement, executions) in statements {
            counts[sql.iter().position(|s| *s == statement).unwrap()] += executions;
        }
        held.push(connection);
    }
    Ok(counts)
}

/// A second viewer retries a missing probe from an already cached detail.
/// The file facts belong to one version, while both detail responses list it.
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn cached_detail_retry_updates_both_views_of_one_file() -> anyhow::Result<()> {
    use serde_json::Value;
    let app = TestApp::spawn().await;
    let pool = &app.state.db;
    let dir = tempfile::tempdir()?;
    let name = format!("group-cache-{}", Uuid::new_v4());
    let library = crate::common::insert_test_library(pool, &name, "movies").await;
    let (viewer, token, _) = app.create_and_login_user(pool, &name, true).await;
    let (other, other_token, _) = app
        .create_and_login_user(pool, &format!("second-{name}"), true)
        .await;
    let version = async |label: &str| {
        let path = dir.path().join(format!("{label}.strm"));
        let mut item = movie_version(library, &name, &path.to_string_lossy(), &name);
        item.container = Some("strm".into());
        items::insert(pool, &item).await
    };
    let hd = version("HD").await?;
    let uhd = version("UHD").await?;
    let detail = async |user: Uuid, key: &str, id: i64| -> anyhow::Result<Value> {
        Ok(app
            .get_auth(&format!("/Users/{user}/Items/{id}"), key)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    };
    let cached = |id| app.state.media_cache.cached_shared_detail(id);
    // The first two HTTP details race on a separate, fully probed movie.
    // Only the winning request should issue the wide and sibling projections.
    let title = format!("ready-{name}");
    let path = dir.path().join("ready.mkv");
    let mut ready = movie_version(library, &title, &path.to_string_lossy(), &title);
    ready.size = Some(1024);
    ready.media_streams = json!([{"Type":"Video","Index":0,"Codec":"h264"}]);
    let ready_id = items::insert(pool, &ready).await?;
    emby_db::repo::playstate::set_favorite(pool, viewer, ready_id, true).await?;

    // Capture both repository statements on an independent connection so the
    // assertion follows the current projection without hard-coding its SQL.
    let capture = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_lazy_with(pool.connect_options().as_ref().clone());
    let row = items::get_by_id(&capture, ready_id).await?.unwrap();
    items::playback_versions(&capture, row).await?;
    let sql = sqlx::query_scalar::<_, String>(
        "SELECT statement FROM pg_prepared_statements
         WHERE statement LIKE '%media_versions%' AND statement NOT LIKE '%pg_prepared_statements%'",
    )
    .fetch_all(&capture)
    .await?;
    capture.close().await;
    assert_eq!(sql.len(), 2);
    let before = detail_load_counts(pool, &sql).await?;
    let (first, second) = tokio::try_join!(
        detail(viewer, &token, ready_id),
        detail(other, &other_token, ready_id),
    )?;
    assert_eq!(first["Name"], title);
    assert_eq!(second["Name"], title);
    assert_eq!(first["UserData"]["IsFavorite"], true);
    assert_eq!(second["UserData"]["IsFavorite"], false);
    let shared = app
        .state
        .media_cache
        .cached_shared_detail(ready_id)
        .unwrap();
    assert!(shared.dto.user_data.is_none());
    assert!(shared.dto.can_download.is_none());
    let after = detail_load_counts(pool, &sql).await?;
    assert_eq!(after, before.into_iter().map(|n| n + 1).collect::<Vec<_>>());

    // A second viewer requesting explicit `?Fields=Overview,Guid` reuses the
    // typed in-process `SharedDetail` cache without re-querying PostgreSQL.
    let cache = &app.state.media_cache;
    cache.invalidate_user_media_read_cache(other).await;
    let with_fields: Value = app
        .get_auth(
            &format!("/Users/{other}/Items/{ready_id}?Fields=Overview,Guid"),
            &other_token,
        )
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(with_fields["Name"], title);
    assert_eq!(with_fields["UserData"]["IsFavorite"], false);
    assert_eq!(detail_load_counts(pool, &sql).await?, after);

    let ready_entity = items::entity_id_for_version(pool, ready_id).await?.unwrap();
    cache
        .invalidate_media_entities_and_versions(&[ready_entity], &[ready_id])
        .await;
    assert!(cache.cached_shared_detail(ready_id).is_none());
    let refreshed = detail(viewer, &token, ready_id).await?;
    assert_eq!(refreshed["UserData"]["IsFavorite"], true);
    let after_revocation = detail_load_counts(pool, &sql).await?;
    assert_eq!(
        after_revocation,
        after.into_iter().map(|n| n + 1).collect::<Vec<_>>()
    );

    // Files have not arrived yet. Let the initial probes finish before the
    // local sidecar becomes available, without relying on the cache TTL.
    for id in [hd, uhd] {
        let body = detail(viewer, &token, id).await?;
        assert_eq!(body["Id"], id.to_string());
        assert_eq!(body["MediaSources"].as_array().unwrap().len(), 2);
        assert!(cached(id).is_some());
    }
    let drained = async || {
        app.state
            .jobs
            .wait_for_active_jobs(std::time::Duration::from_secs(15))
            .await
    };
    assert!(drained().await);
    std::fs::write(dir.path().join("UHD.strm"), "https://127.0.0.1:1/UHD.mkv")?;
    std::fs::write(
        dir.path().join("UHD-mediainfo.json"),
        json!({"MediaSources":[{"Container":"mkv","Size":512,"MediaStreams":[
            {"Index":0,"Type":"Video","Codec":"hevc","Width":3840,"Height":2160}
        ]}]})
        .to_string(),
    )?;
    detail(other, &other_token, uhd).await?;
    assert!(drained().await);
    let hd_row = items::get_by_id(pool, hd).await?.unwrap();
    assert!(hd_row.video_codec.is_none());
    assert_eq!(
        items::get_by_id(pool, uhd)
            .await?
            .unwrap()
            .video_codec
            .as_deref(),
        Some("hevc")
    );
    let uhd_id = uhd.to_string();
    for id in [hd, uhd] {
        assert!(cached(id).is_none(), "stale version detail {id}");
        let body = detail(viewer, &token, id).await?;
        let sources = body["MediaSources"].as_array().unwrap();
        assert_eq!(sources.len(), 2);
        let target = sources
            .iter()
            .find(|source| source["ItemId"] == uhd_id)
            .unwrap();
        assert_eq!(target["MediaStreams"][0]["Codec"], "hevc", "detail {id}");
    }
    assert!(drained().await);

    // The selected UHD file is now complete. Its HD sibling still lacks
    // probe data, but neither the detail nor sibling query should run here.
    let before = detail_load_counts(pool, &sql).await?;
    let selected: Value = app
        .post_auth(&format!("/Items/{uhd}/PlaybackInfo"), &token)
        .json(&json!({"MediaSourceId": format!("mediasource_{uhd}")}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let sources = selected["MediaSources"].as_array().unwrap();
    assert_eq!(sources.len(), 1);
    assert_eq!(sources[0]["ItemId"], uhd_id);
    assert_eq!(sources[0]["MediaStreams"][0]["Codec"], "hevc");
    assert_eq!(detail_load_counts(pool, &sql).await?, before);
    emby_db::repo::libraries::delete(pool, library).await?;
    emby_db::repo::users::delete(pool, other).await?;
    emby_db::repo::users::delete(pool, viewer).await?;
    Ok(())
}
