//! Module 2 contract tests: multi-version entity-level user-state filters & counts,
//! primary-version deletion state migration, primary_version_id selection in
//! NextUp & TMDB collections, people::upsert_stubs deduplication & Unicode lookup,
//! metadata reset / intro columns / live library totals / task cancel.

use chrono::{Duration, Utc};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::common::{TestApp, empty_media_insert, test_pool};

async fn shared_subtitle_file_survives_until_last_reference(pool: &sqlx::PgPool, library: i64) {
    let app = TestApp::spawn().await;
    let (user, token, _) = app
        .create_and_login_user(pool, &Uuid::new_v4().to_string(), true)
        .await;
    let dir = tempfile::tempdir().unwrap();
    sqlx::query("UPDATE libraries SET paths = $1 WHERE id = $2")
        .bind(json!([dir.path()]))
        .bind(library)
        .execute(pool)
        .await
        .unwrap();
    let sub = dir.path().join("Movie.en.srt");
    tokio::fs::write(&sub, b"shared").await.unwrap();
    let mut ids = Vec::new();
    for ext in ["mkv", "mp4"] {
        let mut item = empty_media_insert("Movie".to_owned(), "Movie", library);
        item.path = Some(
            dir.path()
                .join(format!("Movie.{ext}"))
                .to_string_lossy()
                .into_owned(),
        );
        item.media_streams = json!([{"Type":"Subtitle","Index":1,"IsExternal":true,"Path":sub}]);
        ids.push(emby_db::repo::items::insert(pool, &item).await.unwrap());
    }
    for (idx, id) in ids.into_iter().enumerate() {
        let response = app
            .delete_auth(&format!("/Videos/{id}/Subtitles/1"), &token)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 204);
        assert_eq!(tokio::fs::try_exists(&sub).await.unwrap(), idx == 0);
    }
    emby_db::repo::users::delete(pool, user).await.unwrap();
}

/// Contract 1 (H2): Multi-version Movie/Episode user-state filters
/// (`IsPlayed=false`, `IsFavorite=false`, `IsResumable=false`) and
/// `/Items/Counts?IsFavorite=false` must evaluate at the entity level so a
/// watched/favorited/resumable primary version does NOT leak its secondary
/// version into false-filter results or double-count movies.
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn multi_version_user_state_filters_and_counts_use_entity_level() {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();

    let user_id = emby_db::repo::users::insert(
        &pool,
        &format!("mv-user-{suffix}"),
        "",
        &json!({ "IsAdministrator": false, "EnableAllFolders": false }),
        &json!({}),
    )
    .await
    .unwrap();
    let lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("MV Filter Lib {suffix}"),
        "movies",
        &json!(["/tmp/mv-filter-lib"]),
        &json!({}),
    )
    .await
    .unwrap();
    let lib_pub = lib_id;
    // Restrict user to ONLY this isolated library so /Items/Counts reflects exact counts
    emby_db::repo::users::update_policy(
        &pool,
        user_id,
        &json!({
            "IsAdministrator": false,
            "EnableAllFolders": false,
            "EnabledFolders": [lib_id.to_string()]
        }),
    )
    .await
    .unwrap();
    let token = app
        .authenticate_token(&format!("mv-user-{suffix}"), &format!("dev-{suffix}"))
        .await;

    // Movie 1: 2 versions (V1 primary, V2 secondary), marked Played + Favorite on V2
    let mut m1_v1_in = empty_media_insert(format!("Watched Fav Movie {suffix}"), "Movie", lib_id);
    m1_v1_in.path = Some(format!("/tmp/mv-filter-lib/m1-{suffix}-1080p.mkv"));
    m1_v1_in.source_group = Some(format!("group-m1-{suffix}"));
    m1_v1_in.run_time_ticks = Some(72_000_000_000);
    let mut m1_v2_in = empty_media_insert(format!("Watched Fav Movie {suffix}"), "Movie", lib_id);
    m1_v2_in.path = Some(format!("/tmp/mv-filter-lib/m1-{suffix}-4k.mkv"));
    m1_v2_in.source_group = Some(format!("group-m1-{suffix}"));
    m1_v2_in.run_time_ticks = Some(72_000_000_000);

    // Movie 2: 2 versions (V3 primary, V4 secondary), marked Resumable on V3 (not played, not favorite)
    let mut m2_v1_in = empty_media_insert(format!("Resumable Movie {suffix}"), "Movie", lib_id);
    m2_v1_in.path = Some(format!("/tmp/mv-filter-lib/m2-{suffix}-1080p.mkv"));
    m2_v1_in.source_group = Some(format!("group-m2-{suffix}"));
    m2_v1_in.run_time_ticks = Some(72_000_000_000);

    use emby_db::repo::items::insert_independent_scan_files;
    // Files in a shared source group require version membership resolution.
    assert!(
        insert_independent_scan_files(&pool, &[&m1_v1_in, &m1_v2_in])
            .await
            .unwrap()
            .is_none()
    );
    let files = [&m1_v1_in, &m2_v1_in];
    let inserted = insert_independent_scan_files(&pool, &files)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(inserted[0].1, inserted[1].1);
    let (m1_v1, m2_v1) = (inserted[0].0, inserted[1].0);
    // Even a single occupied group rules out inserting all-new owners.
    assert!(
        insert_independent_scan_files(&pool, &files)
            .await
            .unwrap()
            .is_none()
    );
    let m1_v2 = emby_db::repo::items::insert(&pool, &m1_v2_in)
        .await
        .unwrap();

    let mut m2_v2_in = empty_media_insert(format!("Resumable Movie {suffix}"), "Movie", lib_id);
    m2_v2_in.path = Some(format!("/tmp/mv-filter-lib/m2-{suffix}-4k.mkv"));
    m2_v2_in.source_group = Some(format!("group-m2-{suffix}"));
    m2_v2_in.run_time_ticks = Some(72_000_000_000);
    let m2_v2 = emby_db::repo::items::insert(&pool, &m2_v2_in)
        .await
        .unwrap();

    let m1_v1_pub = m1_v1.to_string();
    let m1_v2_pub = m1_v2.to_string();
    let m2_v1_pub = m2_v1.to_string();
    let m2_v2_pub = m2_v2.to_string();

    // Only the secondary version carries the flags.
    assert_eq!(
        app.post(&format!("/Users/{user_id}/PlayedItems/{m1_v2_pub}"))
            .header("X-Emby-Token", &token)
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        app.post(&format!("/Users/{user_id}/FavoriteItems/{m1_v2_pub}"))
            .header("X-Emby-Token", &token)
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    // Mark M2 (V3) resumable (mid-playback, unplayed)
    emby_db::repo::playstate::update_from_user_data(
        &pool,
        user_id,
        m2_v1,
        Some(15_000_000_000),
        Some(false),
        None,
    )
    .await
    .unwrap();

    let favorites: Value = app
        .get(&format!(
            "/Users/{user_id}/Items?ParentId={lib_pub}&Recursive=true&IncludeItemTypes=Movie&Filters=IsFavorite"
        ))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(favorites["TotalRecordCount"], 1);
    assert_eq!(favorites["Items"][0]["Id"], m1_v1_pub);
    assert_eq!(favorites["Items"][0]["UserData"]["IsFavorite"], true);
    assert_eq!(favorites["Items"][0]["UserData"]["Played"], true);

    // 1. IsPlayed=false MUST return ONLY M2 (primary V3), NEVER M1 (V1 or V2)
    let unplayed: Value = app
        .get(&format!(
            "/Users/{user_id}/Items?ParentId={lib_pub}&Recursive=true&IncludeItemTypes=Movie&IsPlayed=false"
        ))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let unplayed_ids: Vec<&str> = unplayed["Items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|i| i["Id"].as_str())
        .collect();
    assert_eq!(
        unplayed_ids,
        vec![m2_v1_pub.as_str()],
        "IsPlayed=false must exclude watched multi-version M1 (including secondary V2 {m1_v2_pub}), got {unplayed_ids:?}"
    );
    assert_eq!(unplayed["TotalRecordCount"], 1);

    // 2. IsFavorite=false MUST return ONLY M2 (primary V3), NEVER M1 (V1 or V2)
    let non_fav: Value = app
        .get(&format!(
            "/Users/{user_id}/Items?ParentId={lib_pub}&Recursive=true&IncludeItemTypes=Movie&IsFavorite=false"
        ))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let non_fav_ids: Vec<&str> = non_fav["Items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|i| i["Id"].as_str())
        .collect();
    assert_eq!(
        non_fav_ids,
        vec![m2_v1_pub.as_str()],
        "IsFavorite=false must exclude favorited multi-version M1, got {non_fav_ids:?}"
    );
    assert_eq!(non_fav["TotalRecordCount"], 1);

    // 3. Filters=IsResumable returns M2 (V3); IsResumable=false returns ONLY M1 (V1), NEVER M2 (V3 or V4)
    let non_resumable: Value = app
        .get(&format!(
            "/Users/{user_id}/Items?ParentId={lib_pub}&Recursive=true&IncludeItemTypes=Movie&IsResumable=false"
        ))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let non_resumable_ids: Vec<&str> = non_resumable["Items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|i| i["Id"].as_str())
        .collect();
    assert_eq!(
        non_resumable_ids,
        vec![m1_v1_pub.as_str()],
        "IsResumable=false must exclude resumable multi-version M2 (including secondary V4 {m2_v2_pub}), got {non_resumable_ids:?}"
    );
    assert_eq!(non_resumable["TotalRecordCount"], 1);

    // 4. /Items/Counts?IsFavorite=true == 1 AND IsFavorite=false == 1 (zero double counting)
    let fav_counts: Value = app
        .get(&format!("/Items/Counts?UserId={user_id}&IsFavorite=true"))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(fav_counts["MovieCount"], 1);

    let non_fav_counts: Value = app
        .get(&format!("/Items/Counts?UserId={user_id}&IsFavorite=false"))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        non_fav_counts["MovieCount"], 1,
        "Favorited multi-version Movie must NOT also be counted under IsFavorite=false"
    );

    // Cleanup
    let _ = emby_db::repo::items::delete_many(&pool, &[m1_v1, m1_v2, m2_v1, m2_v2]).await;
    let _ = emby_db::repo::libraries::delete(&pool, lib_id).await;
    let _ = emby_db::repo::users::delete(&pool, user_id).await;
}

/// Contract 2 (M1): Deleting the primary version of a multi-version entity when
/// a sibling survives must migrate/merge `user_item_data`, `collection_items`,
/// and `playlist_items` to the surviving primary version instead of letting
/// `ON DELETE CASCADE` wipe them out.
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn deleting_primary_version_migrates_userdata_collections_and_playlists_to_survivor() {
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();

    let user_id = emby_db::repo::users::insert(
        &pool,
        &format!("migrate-user-{suffix}"),
        "",
        &json!({ "IsAdministrator": false, "EnableAllFolders": true }),
        &json!({}),
    )
    .await
    .unwrap();
    let lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("Migrate Lib {suffix}"),
        "movies",
        &json!(["/tmp/migrate-lib"]),
        &json!({}),
    )
    .await
    .unwrap();

    let mut v1_in = empty_media_insert(format!("Upgraded Movie {suffix}"), "Movie", lib_id);
    v1_in.path = Some(format!("/tmp/migrate-lib/movie-{suffix}-1080p.mkv"));
    v1_in.source_group = Some(format!("grp-mig-{suffix}"));
    v1_in.run_time_ticks = Some(72_000_000_000);
    let v1 = emby_db::repo::items::insert(&pool, &v1_in).await.unwrap();

    let mut v2_in = empty_media_insert(format!("Upgraded Movie {suffix}"), "Movie", lib_id);
    v2_in.path = Some(format!("/tmp/migrate-lib/movie-{suffix}-4k.mkv"));
    v2_in.source_group = Some(format!("grp-mig-{suffix}"));
    v2_in.run_time_ticks = Some(72_000_000_000);
    let v2 = emby_db::repo::items::insert(&pool, &v2_in).await.unwrap();

    // Record user_item_data on V1 (primary)
    emby_db::repo::playstate::update_from_user_data(
        &pool,
        user_id,
        v1,
        Some(300_000_000),
        Some(true),
        Some(3),
    )
    .await
    .unwrap();
    emby_db::repo::playstate::set_favorite(&pool, user_id, v1, true)
        .await
        .unwrap();

    // V2 shares the same entity `user_data_key`, so it immediately sees V1's
    // state and updating resume position via V2 updates the shared work state.
    let shared_before_delete = emby_db::repo::playstate::get(&pool, user_id, v2)
        .await
        .unwrap()
        .expect("V2 must share V1's content-addressed user_item_data");
    assert!(shared_before_delete.played);
    assert!(shared_before_delete.is_favorite);
    assert_eq!(shared_before_delete.play_count, 3);

    emby_db::repo::playstate::update_from_user_data(
        &pool,
        user_id,
        v2,
        Some(20_000_000),
        Some(false),
        None,
    )
    .await
    .unwrap();
    let latest = emby_db::repo::playstate::get(&pool, user_id, v2)
        .await
        .unwrap()
        .unwrap();

    // Add V1 to a collection and a playlist
    let col_id = emby_db::repo::collections::insert_with_items(
        &pool,
        &format!("Migrate BoxSet {suffix}"),
        None,
        &[v1],
        false,
    )
    .await
    .unwrap();
    let (pl_id, _) = emby_db::repo::playlists::insert_with_items(
        &pool,
        &format!("Migrate Playlist {suffix}"),
        user_id,
        Some("Video"),
        &[v1],
    )
    .await
    .unwrap();

    // Delete V1 (e.g. 1080p removed after 4K upgrade); V2 survives
    let cleanup = emby_db::repo::items::delete_many(&pool, &[v1])
        .await
        .unwrap();
    assert_eq!(cleanup.version_ids, vec![v1]);
    assert!(
        cleanup.entity_ids.is_empty(),
        "Entity must survive while V2 still exists"
    );

    // V2 must retain the shared user_item_data, collection membership, and playlist entry
    let preserved_ud = emby_db::repo::playstate::get(&pool, user_id, v2)
        .await
        .unwrap()
        .expect("user_item_data must survive deletion of version V1");
    assert!(!preserved_ud.played);
    assert!(preserved_ud.is_favorite);
    assert_eq!(preserved_ud.playback_position_ticks, 20_000_000);
    assert_eq!(preserved_ud.last_played_date, latest.last_played_date);
    assert_eq!(preserved_ud.play_count, 3);

    let col_items = emby_db::repo::items::query_ordered_version_ids(
        &pool,
        &emby_db::repo::items::ItemQuery {
            collection_id: Some(col_id),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(
        col_items,
        vec![v2],
        "collection_items must resolve to surviving version V2"
    );

    let pl_items = emby_db::repo::playlists::get_visible_items_page_with_policy(
        &pool,
        pl_id,
        &[lib_id],
        emby_db::repo::VisibilityPolicy::default(),
        0,
        100,
    )
    .await
    .unwrap();
    assert_eq!(
        pl_items.iter().map(|e| e.item_id).collect::<Vec<_>>(),
        vec![v2],
        "playlist_items must resolve to surviving version V2"
    );

    // Cleanup
    let _ = emby_db::repo::playlists::delete(&pool, pl_id).await;
    let _ = emby_db::repo::collections::delete(&pool, col_id).await;
    let _ = emby_db::repo::items::delete(&pool, v2).await;
    let _ = emby_db::repo::libraries::delete(&pool, lib_id).await;
    let _ = emby_db::repo::users::delete(&pool, user_id).await;
}

/// Contract 3 (M2): `get_next_up_global` and
/// `list_library_movie_version_ids_by_tmdb_collection` must always select
/// `media_entities.primary_version_id` rather than an arbitrary secondary version.
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn next_up_global_and_tmdb_collection_always_select_primary_version_id() {
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();

    let user_id = emby_db::repo::users::insert(
        &pool,
        &format!("prim-user-{suffix}"),
        "",
        &json!({ "IsAdministrator": false, "EnableAllFolders": true }),
        &json!({}),
    )
    .await
    .unwrap();
    let tv_lib = emby_db::repo::libraries::insert(
        &pool,
        &format!("Prim TV Lib {suffix}"),
        "tvshows",
        &json!(["/tmp/prim-tv"]),
        &json!({}),
    )
    .await
    .unwrap();
    let mv_lib = emby_db::repo::libraries::insert(
        &pool,
        &format!("Prim Movie Lib {suffix}"),
        "movies",
        &json!(["/tmp/prim-mv"]),
        &json!({}),
    )
    .await
    .unwrap();

    // TV Series + Season + Ep 1 (watched) + Ep 2 (2 versions where LARGER UUID is probed/primary)
    let mut series_in = empty_media_insert(format!("Prim Series {suffix}"), "Series", tv_lib);
    series_in.is_folder = true;
    series_in.is_synthetic = true;
    let series_id = emby_db::repo::items::insert(&pool, &series_in)
        .await
        .unwrap();

    let mut season_in = empty_media_insert("Season 1".into(), "Season", tv_lib);
    season_in.is_folder = true;
    season_in.is_synthetic = true;
    season_in.parent_id = Some(series_id);
    season_in.series_id = Some(series_id);
    season_in.index_number = Some(1);
    let season_id = emby_db::repo::items::insert(&pool, &season_in)
        .await
        .unwrap();

    let mut ep1_in = empty_media_insert("Ep 1".into(), "Episode", tv_lib);
    ep1_in.parent_id = Some(season_id);
    ep1_in.series_id = Some(series_id);
    ep1_in.season_id = Some(season_id);
    ep1_in.parent_index_number = Some(1);
    ep1_in.index_number = Some(1);
    ep1_in.path = Some(format!("/tmp/prim-tv/{suffix}/s01e01.mkv"));
    ep1_in.run_time_ticks = Some(25_000_000_000);
    let ep1_id = emby_db::repo::items::insert(&pool, &ep1_in).await.unwrap();

    let mut ep2_a_in = empty_media_insert("Ep 2".into(), "Episode", tv_lib);
    ep2_a_in.parent_id = Some(season_id);
    ep2_a_in.series_id = Some(series_id);
    ep2_a_in.season_id = Some(season_id);
    ep2_a_in.parent_index_number = Some(1);
    ep2_a_in.index_number = Some(2);
    ep2_a_in.source_group = Some(format!("ep2-grp-{suffix}"));
    ep2_a_in.path = Some(format!("/tmp/prim-tv/{suffix}/s01e02-a.mkv"));
    let ep2_a = emby_db::repo::items::insert(&pool, &ep2_a_in)
        .await
        .unwrap();

    let mut ep2_b_in = empty_media_insert("Ep 2".into(), "Episode", tv_lib);
    ep2_b_in.parent_id = Some(season_id);
    ep2_b_in.series_id = Some(series_id);
    ep2_b_in.season_id = Some(season_id);
    ep2_b_in.parent_index_number = Some(1);
    ep2_b_in.index_number = Some(2);
    ep2_b_in.source_group = Some(format!("ep2-grp-{suffix}"));
    ep2_b_in.path = Some(format!("/tmp/prim-tv/{suffix}/s01e02-b.mkv"));
    let ep2_b = emby_db::repo::items::insert(&pool, &ep2_b_in)
        .await
        .unwrap();

    // Give the LARGER UUID a probed run_time_ticks so it becomes primary_version_id,
    // while the SMALLER UUID stays NULL (so ORDER BY version.id ASC would pick the wrong one!).
    let ep2_primary = ep2_a.max(ep2_b);
    let ep2_observed = emby_db::repo::items::get_by_id(&pool, ep2_primary)
        .await
        .unwrap()
        .unwrap();
    emby_db::repo::items::persist_probed_media(
        &pool,
        &ep2_observed,
        &emby_core::media_info::ProbedMediaFields {
            media_sources: json!([]),
            media_streams: json!([]),
            video_codec: Some("hevc".into()),
            audio_codec: Some("aac".into()),
            width: Some(1920),
            height: Some(1080),
            frame_rate: Some(24.0),
            container: Some("mkv".into()),
            size: Some(1_000_000),
            bitrate: None,
            run_time_ticks: Some(25_000_000_000),
            has_av_stream: true,
        },
    )
    .await
    .unwrap();

    emby_db::repo::playstate::mark_played(&pool, user_id, ep1_id, Utc::now())
        .await
        .unwrap();

    let (next_up_rows, _) = emby_db::repo::items::get_next_up_global_with_policy(
        &pool,
        user_id,
        &[tv_lib],
        None,
        Default::default(),
        0,
        10,
        true,
        Default::default(),
    )
    .await
    .unwrap();
    let next_up_ids: Vec<i64> = next_up_rows.iter().map(|r| r.id).collect();
    assert_eq!(
        next_up_ids,
        vec![ep2_primary],
        "get_next_up_global must return primary_version_id ({ep2_primary}), got {next_up_ids:?}"
    );

    // TMDB collection movie: older unprobed version vs newer probed version (primary_version_id)
    let tmdb_col_id = format!("col-{suffix}");
    let mut mv_old_in = empty_media_insert(format!("Saga Part 1 {suffix}"), "Movie", mv_lib);
    mv_old_in.path = Some(format!("/tmp/prim-mv/{suffix}/old.mkv"));
    mv_old_in.source_group = Some(format!("mv-col-grp-{suffix}"));
    mv_old_in.date_created = Utc::now() - Duration::hours(2);
    mv_old_in.tmdb_collection_id = Some(tmdb_col_id.clone());
    mv_old_in.tmdb_collection_name = Some("Saga Collection".into());
    let mv_old = emby_db::repo::items::insert(&pool, &mv_old_in)
        .await
        .unwrap();

    let mut mv_new_in = empty_media_insert(format!("Saga Part 1 {suffix}"), "Movie", mv_lib);
    mv_new_in.path = Some(format!("/tmp/prim-mv/{suffix}/new-probed.mkv"));
    mv_new_in.source_group = Some(format!("mv-col-grp-{suffix}"));
    mv_new_in.date_created = Utc::now();
    mv_new_in.run_time_ticks = Some(72_000_000_000);
    let mv_new = emby_db::repo::items::insert(&pool, &mv_new_in)
        .await
        .unwrap();

    let col_version_ids =
        emby_db::repo::collections::list_library_movie_version_ids_by_tmdb_collection(
            &pool,
            mv_lib,
            &tmdb_col_id,
        )
        .await
        .unwrap();
    assert_eq!(
        col_version_ids,
        vec![mv_new],
        "TMDB collection movie lookup must select primary_version_id ({mv_new}), not older unprobed {mv_old}"
    );

    // Cleanup
    let _ = emby_db::repo::items::delete_many(
        &pool,
        &[ep1_id, ep2_a, ep2_b, season_id, series_id, mv_old, mv_new],
    )
    .await;
    let _ = emby_db::repo::libraries::delete(&pool, tv_lib).await;
    let _ = emby_db::repo::libraries::delete(&pool, mv_lib).await;
    let _ = emby_db::repo::users::delete(&pool, user_id).await;
}

/// Contract 4 (H3, H4, L1): `people::upsert_stubs` must handle duplicate
/// `identity_key` entries in one batch without failing with SQLSTATE 21000,
/// and `/Persons` + `/Persons?SearchTerm=` must resolve Unicode-accented person
/// names (e.g. `"Édith Piaf"`) using full Unicode lowercasing and bigram search.
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn people_upsert_stubs_deduplicates_and_unicode_person_lookup_works() {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();

    let edith_key = format!("tmdb-edith-{suffix}");
    let dup_key = format!("tmdb-dup-{suffix}");
    let edith_name = format!("Édith Piaf {suffix}");

    // Deliberately pass duplicate identity_keys in reverse order with split fields
    let stubs = vec![
        emby_db::repo::people::PersonStub {
            identity_key: dup_key.clone(),
            name: String::new(),
            provider_ids: json!({ "Tmdb": "1001" }),
            image_url: None,
        },
        emby_db::repo::people::PersonStub {
            identity_key: edith_key.clone(),
            name: edith_name.clone(),
            provider_ids: json!({ "Tmdb": "2002" }),
            image_url: Some("https://example.invalid/edith.jpg".into()),
        },
        emby_db::repo::people::PersonStub {
            identity_key: dup_key.clone(),
            name: format!("Duplicate Actor {suffix}"),
            provider_ids: json!({ "Imdb": "nm0001001" }),
            image_url: Some("https://example.invalid/dup.jpg".into()),
        },
    ];
    let rows = emby_db::repo::people::upsert_stubs(&pool, &stubs)
        .await
        .expect("upsert_stubs must deduplicate duplicate identity_keys instead of crashing");
    assert_eq!(rows.len(), 2);
    let dup_row = rows.iter().find(|r| r.identity_key == dup_key).unwrap();
    assert_eq!(dup_row.name, format!("Duplicate Actor {suffix}"));
    assert_eq!(dup_row.provider_ids["Tmdb"], "1001");
    assert_eq!(dup_row.provider_ids["Imdb"], "nm0001001");
    assert_eq!(
        dup_row.image_url.as_deref(),
        Some("https://example.invalid/dup.jpg")
    );
    let edith_row = rows.iter().find(|r| r.identity_key == edith_key).unwrap();
    let edith_pub = edith_row.id.to_string();

    // Attach Édith Piaf to a movie in a library and query /Persons?SearchTerm=Édith
    let user_id = emby_db::repo::users::insert(
        &pool,
        &format!("unicode-user-{suffix}"),
        "",
        &json!({ "IsAdministrator": false, "EnableAllFolders": true }),
        &json!({}),
    )
    .await
    .unwrap();
    let token = app
        .authenticate_token(&format!("unicode-user-{suffix}"), &format!("u-{suffix}"))
        .await;
    let lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("Unicode Lib {suffix}"),
        "movies",
        &json!(["/tmp/unicode-lib"]),
        &json!({}),
    )
    .await
    .unwrap();
    let mut mv_in = empty_media_insert(format!("La Vie {suffix}"), "Movie", lib_id);
    mv_in.path = Some(format!("/tmp/unicode-lib/{suffix}.mkv"));
    mv_in.people = json!([{ "Name": edith_name, "Id": edith_key, "Type": "Actor" }]);
    let mv_id = emby_db::repo::items::insert(&pool, &mv_in).await.unwrap();

    // Search with uppercase Unicode É (%C3%89dith) -> must find Édith AND resolve stored numeric public_id
    let resp: Value = app
        .get(&format!(
            "/Persons?UserId={user_id}&SearchTerm=%C3%89dith%20Piaf%20{suffix}"
        ))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let items = resp["Items"].as_array().unwrap();
    assert_eq!(
        items.len(),
        1,
        "Expected Édith Piaf in /Persons search, got {resp}"
    );
    assert_eq!(
        items[0]["Id"].as_str(),
        Some(edith_pub.as_str()),
        "Unicode-accented person must resolve stored canonical person public_id instead of synthetic fallback"
    );

    // Cleanup
    let _ = emby_db::repo::items::delete(&pool, mv_id).await;
    let _ = emby_db::repo::libraries::delete(&pool, lib_id).await;
    let _ = emby_db::repo::users::delete(&pool, user_id).await;
    let _ = sqlx::query("DELETE FROM people WHERE identity_key = ANY($1)")
        .bind(vec![edith_key, dup_key])
        .execute(&pool)
        .await;
}

/// Contract 5 (M4, M5, L2):
/// - `reset_metadata_fields_for_versions` clears `tmdb_collection_id`/`tmdb_collection_name`.
/// - `update_chapters` syncs typed `intro_start_ticks`/`intro_end_ticks`/`credits_start_ticks`
///   so `list_episode_intros` works strictly from indexed typed columns.
/// - `POST /Videos/MergeVersions` and `DELETE /Items/{id}` change live library totals
///   immediately so `/Items/Counts` stays accurate.
/// - `tasks::request_cancel` atomically rejects non-running/missing tasks.
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn metadata_reset_chapters_intros_counts_refresh_and_task_cancel_contracts() {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();

    let admin_id = emby_db::repo::users::insert(
        &pool,
        &format!("m5-admin-{suffix}"),
        "",
        &json!({
            "IsAdministrator": true,
            "EnableAllFolders": true,
            "EnableContentDeletion": true
        }),
        &json!({}),
    )
    .await
    .unwrap();
    let lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("M5 Lib {suffix}"),
        "movies",
        &json!(["/tmp/m5-lib"]),
        &json!({}),
    )
    .await
    .unwrap();
    let viewer_id = emby_db::repo::users::insert(
        &pool,
        &format!("m5-viewer-{suffix}"),
        "",
        &json!({
            "IsAdministrator": false,
            "EnableAllFolders": false,
            "EnabledFolders": [lib_id.to_string()]
        }),
        &json!({}),
    )
    .await
    .unwrap();
    let admin_token = app
        .authenticate_token(&format!("m5-admin-{suffix}"), &format!("a-{suffix}"))
        .await;
    let viewer_token = app
        .authenticate_token(&format!("m5-viewer-{suffix}"), &format!("v-{suffix}"))
        .await;

    // 1. reset_metadata_fields_for_versions must clear tmdb_collection_id & tmdb_collection_name
    let mut m1_in = empty_media_insert(format!("Collection Movie {suffix}"), "Movie", lib_id);
    m1_in.path = Some(format!("/tmp/m5-lib/m1-{suffix}.mkv"));
    m1_in.provider_ids = json!({ "Tmdb": format!("90001{suffix}") });
    m1_in.tmdb_collection_id = Some("77777".into());
    m1_in.tmdb_collection_name = Some("Old Collection".into());
    let m1 = emby_db::repo::items::insert(&pool, &m1_in).await.unwrap();

    emby_db::repo::items::reset_metadata_fields_for_versions(&pool, &[m1])
        .await
        .unwrap();
    let m1_after = emby_db::repo::items::get_by_id(&pool, m1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        m1_after.tmdb_collection_id, None,
        "reset_metadata_fields_for_versions must clear stale tmdb_collection_id"
    );
    assert_eq!(
        m1_after.tmdb_collection_name, None,
        "reset_metadata_fields_for_versions must clear stale tmdb_collection_name"
    );

    // 2. update_chapters must sync typed intro_start_ticks/intro_end_ticks/credits_start_ticks
    let mut ep_in = empty_media_insert(format!("Intro Ep {suffix}"), "Episode", lib_id);
    ep_in.path = Some(format!("/tmp/m5-lib/ep-{suffix}.mkv"));
    let ep = emby_db::repo::items::insert(&pool, &ep_in).await.unwrap();
    let ep_pub = ep;
    emby_db::repo::items::update_chapters(
        &pool,
        ep,
        &json!([
            { "StartPositionTicks": 100_000_000_i64, "Name": "IntroStart", "MarkerType": "IntroStart" },
            { "StartPositionTicks": 900_000_000_i64, "Name": "IntroEnd", "MarkerType": "IntroEnd" },
            { "StartPositionTicks": 20_000_000_000_i64, "Name": "CreditsStart", "MarkerType": "CreditsStart" }
        ]),
    )
    .await
    .unwrap();
    let ep_after = emby_db::repo::items::get_by_id(&pool, ep)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        ep_after.intro_start_ticks,
        Some(100_000_000),
        "update_chapters must populate typed intro_start_ticks"
    );
    assert_eq!(
        ep_after.intro_end_ticks,
        Some(900_000_000),
        "update_chapters must populate typed intro_end_ticks"
    );
    assert_eq!(
        ep_after.credits_start_ticks,
        Some(20_000_000_000),
        "update_chapters must populate typed credits_start_ticks"
    );
    let intros = emby_db::repo::items::list_episode_intros(&pool)
        .await
        .unwrap();
    assert!(
        intros
            .iter()
            .any(|(pid, _, s, e)| *pid == ep_pub && *s == 100_000_000 && *e == 900_000_000),
        "list_episode_intros must include the episode updated via update_chapters"
    );

    // 3. live counts remain accurate after Videos/MergeVersions and DELETE /Items/{id}
    let mut m2_in = empty_media_insert(format!("Merge Movie A {suffix}"), "Movie", lib_id);
    m2_in.original_title = Some("SplitSourceAlias".into());
    m2_in.path = Some(format!("/tmp/m5-lib/m2-{suffix}.mkv"));
    m2_in.tags = json!(["mature"]);
    m2_in.official_rating = Some("R".into());
    let m2 = emby_db::repo::items::insert(&pool, &m2_in).await.unwrap();
    let mut m3_in = empty_media_insert(format!("Merge Movie B {suffix}"), "Movie", lib_id);
    m3_in.path = Some(format!("/tmp/m5-lib/m3-{suffix}.mkv"));
    let m3 = emby_db::repo::items::insert(&pool, &m3_in).await.unwrap();

    let counts_initial: Value = app
        .get(&format!("/Items/Counts?UserId={viewer_id}"))
        .header("X-Emby-Token", &viewer_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(counts_initial["MovieCount"], 3);

    // Losing the requested primary (or one secondary) cannot turn a
    // three-file selection into a different two-file merge.
    for ids in [
        format!("{},{m2},{m3}", i64::MAX),
        format!("{m2},{m3},{}", i64::MAX),
    ] {
        let stale = app
            .post_auth(&format!("/Videos/MergeVersions?Ids={ids}"), &admin_token)
            .send()
            .await
            .unwrap();
        assert_eq!(stale.status(), 400);
        let keys: std::collections::HashMap<i64, i64> = emby_db::repo::items::get_by_ids_projected(
            &pool,
            &[m2, m3],
            emby_db::repo::items::MediaItemFields::BASIC,
        )
        .await
        .unwrap()
        .into_iter()
        .map(|r| (r.id, r.content_id))
        .collect();
        assert_ne!(keys[&m2], keys[&m3]);
    }

    // Merge m2 and m3 -> MovieCount must drop from 3 to 2 immediately
    let merge_resp = app
        .post(&format!("/Videos/MergeVersions?Ids={m2},{m3}"))
        .header("X-Emby-Token", &admin_token)
        .send()
        .await
        .unwrap();
    assert_eq!(merge_resp.status(), 204);

    let counts_after_merge: Value = app
        .get(&format!("/Items/Counts?UserId={viewer_id}"))
        .header("X-Emby-Token", &viewer_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        counts_after_merge["MovieCount"], 2,
        "Videos/MergeVersions must change the live count immediately"
    );

    // Delete m1 via API -> MovieCount must drop from 2 to 1 immediately
    let m1_pub = m1_after.id;
    let del_resp = app
        .delete(&format!("/Items/{m1_pub}"))
        .header("X-Emby-Token", &admin_token)
        .send()
        .await
        .unwrap();
    assert_eq!(del_resp.status(), 204);

    let counts_after_del: Value = app
        .get(&format!("/Items/Counts?UserId={viewer_id}"))
        .header("X-Emby-Token", &viewer_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        counts_after_del["MovieCount"], 1,
        "DELETE /Items/{{id}} must change the live count immediately"
    );

    check_split_video_sources(
        &app,
        &pool,
        &admin_token,
        viewer_id,
        &viewer_token,
        [m2, m3],
    )
    .await;
    check_video_merge_rejected(&app, &pool, &admin_token, lib_id).await;

    // 4. tasks::request_cancel returns NotFound for unknown ID and NotRunning for Idle task
    assert!(matches!(
        emby_db::repo::tasks::request_cancel(&pool, &format!("missing-task-{suffix}"))
            .await
            .unwrap(),
        emby_db::repo::tasks::CancelTaskResult::NotFound
    ));
    let task_id = format!("idle-task-{suffix}");
    sqlx::query(
        r#"INSERT INTO scheduled_tasks (id, key, name, state, triggers)
           VALUES ($1, $2, $3, 'Idle', '[]'::jsonb)"#,
    )
    .bind(&task_id)
    .bind(&task_id)
    .bind("Idle Test Task")
    .execute(&pool)
    .await
    .unwrap();
    assert!(matches!(
        emby_db::repo::tasks::request_cancel(&pool, &task_id)
            .await
            .unwrap(),
        emby_db::repo::tasks::CancelTaskResult::NotRunning
    ));

    // Cleanup
    let _ = sqlx::query("DELETE FROM scheduled_tasks WHERE id = $1")
        .bind(&task_id)
        .execute(&pool)
        .await;
    let _ = emby_db::repo::items::delete_many(&pool, &[m2, m3, ep]).await;
    let _ = emby_db::repo::libraries::delete(&pool, lib_id).await;
    let _ = emby_db::repo::users::delete(&pool, viewer_id).await;
    let _ = emby_db::repo::users::delete(&pool, admin_id).await;
}

async fn check_video_merge_rejected(app: &TestApp, pool: &sqlx::PgPool, admin: &str, library: i64) {
    use emby_db::repo::items;

    let insert = async |name: &str| {
        let mut item = empty_media_insert(name.into(), "Video", library);
        item.path = Some(format!("/tmp/m5-lib/{name}-{library}.mkv"));
        items::insert(pool, &item).await.unwrap()
    };
    let first = insert("Clip A").await;
    let second = insert("Clip B").await;
    let snapshot = async |id| {
        let row = items::get_by_id(pool, id).await.unwrap().unwrap();
        (
            row.entity_id,
            row.presentation_id,
            row.content_id,
            row.name,
            row.path,
        )
    };
    let before = [snapshot(first).await, snapshot(second).await];
    assert_ne!(before[0].0, before[1].0);
    let response = app
        .post_auth(
            &format!("/Videos/MergeVersions?Ids={first},{second}"),
            admin,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 400);
    assert_eq!([snapshot(first).await, snapshot(second).await], before);
    items::delete_many(pool, &[first, second]).await.unwrap();
}

async fn check_split_video_sources(
    app: &TestApp,
    pool: &sqlx::PgPool,
    admin: &str,
    viewer: Uuid,
    token: &str,
    [first, second]: [i64; 2],
) {
    use emby_db::repo::items;
    let detail = |id: i64| app.get_auth(&format!("/Users/{viewer}/Items/{id}"), token);
    let original = items::get_by_id(pool, first).await.unwrap().unwrap();
    let merged: Value = detail(first)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(merged["MediaSources"].as_array().unwrap().len(), 2);
    let endpoint = format!("/Videos/{first}/AlternateSources");
    for request in [
        app.delete_auth(&endpoint, admin),
        app.post_auth(&format!("{endpoint}/Delete"), admin),
    ] {
        assert_eq!(request.send().await.unwrap().status(), 204);
        let keys: std::collections::HashMap<i64, i64> =
            items::get_by_ids_projected(pool, &[first, second], items::MediaItemFields::BASIC)
                .await
                .unwrap()
                .into_iter()
                .map(|r| (r.id, r.content_id))
                .collect();
        assert_ne!(keys[&first], keys[&second]);
        for id in [first, second] {
            let row = items::get_by_id(pool, id).await.unwrap().unwrap();
            assert_eq!(row.official_rating, original.official_rating);
            assert_eq!(row.tags, original.tags);
            assert_eq!(row.entity_id == original.entity_id, id == first);
            let body: Value = detail(id)
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(body["Id"], id.to_string());
            assert_eq!(body["MediaSources"].as_array().unwrap().len(), 1);
            assert_eq!(body["MediaSources"][0]["ItemId"], id.to_string());
            assert_eq!(body["MediaSources"][0]["Path"], json!(row.path));
        }
        let counts: Value = app
            .get_auth(&format!("/Items/Counts?UserId={viewer}"), token)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(counts["MovieCount"], 2);
    }
    // Splitting keeps the original title only on the selected entity.
    let results: Value = app
        .get_auth(
            &format!("/Users/{viewer}/Items?Recursive=true&IncludeItemTypes=Movie&SearchTerm=SplitSourceAlias"),
            token,
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(results["TotalRecordCount"], 1);
    assert_eq!(results["Items"][0]["Id"], first.to_string());
}

#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn concurrent_probe_and_subtitle_edits_keep_both_stream_lists_in_sync() {
    use emby_db::repo::items;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4();
    let lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("Probe {suffix}"),
        "movies",
        &json!(["/tmp/probe"]),
        &json!({}),
    )
    .await
    .unwrap();
    let mut movie = empty_media_insert(format!("Probe {suffix}"), "Movie", lib_id);
    movie.path = Some(format!("/tmp/probe/{suffix}.mkv"));
    movie.media_streams = json!([
        {"Type": "Subtitle", "Index": 1, "IsExternal": true, "Path": "sidecar.srt"}
    ]);
    let id = items::insert(&pool, &movie).await.unwrap();
    let fields = emby_core::media_info::ProbedMediaFields {
        media_streams: json!([{"Type": "Video", "Index": 0}]),
        media_sources: json!([{"Id": "main"}]),
        video_codec: Some("h264".into()),
        audio_codec: None,
        width: None,
        height: None,
        frame_rate: None,
        container: None,
        size: None,
        bitrate: None,
        run_time_ticks: None,
        has_av_stream: true,
    };
    // First STRM resolution and token rotation retain the content revision,
    // but neither may accept probe output from an earlier target.
    movie.path = Some(format!("/tmp/probe/{suffix}.strm"));
    movie.chapters = json!([
        {"StartPositionTicks": 0, "MarkerType": "Chapter"},
        {"StartPositionTicks": 10, "MarkerType": "IntroStart"},
        {"StartPositionTicks": 20, "MarkerType": "IntroEnd"},
        {"StartPositionTicks": 90, "MarkerType": "CreditsStart"}
    ]);
    let strm_id = items::insert(&pool, &movie).await.unwrap();
    let mut snapshot = items::get_by_id(&pool, strm_id).await.unwrap().unwrap();
    assert!(snapshot.strm_target.is_none());
    let read_scan = || {
        items::get_scanner_items_by_paths(
            &pool,
            lib_id,
            std::slice::from_ref(movie.path.as_ref().unwrap()),
        )
    };
    let stale_target = || items::ScanUpdate {
        new_target: Some("https://example.test/stale".into()),
        ..Default::default()
    };
    for token in ["a", "b"] {
        let mut scan = read_scan().await.unwrap().pop().unwrap();
        let target = format!("https://example.test/v?token={token}");
        let mut fresh_scan = read_scan().await.unwrap().pop().unwrap();
        fresh_scan
            .apply_scan(
                &pool,
                items::ScanUpdate {
                    new_target: Some(target),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(
            scan.apply_scan(&pool, stale_target())
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            !items::persist_probed_media(&pool, &snapshot, &fields)
                .await
                .unwrap()
        );
        let current = items::get_by_id(&pool, strm_id).await.unwrap().unwrap();
        assert_eq!(current.content_revision, snapshot.content_revision);
        assert!(current.video_codec.is_none());
        snapshot = current;
    }
    assert!(
        items::persist_probed_media(&pool, &snapshot, &fields)
            .await
            .unwrap()
    );

    let mut scan = read_scan().await.unwrap().pop().unwrap();
    // Bad field locks must be rejected at the source, even on direct writes.
    for bad in [json!({}), json!(["Name", 1]), json!([null])] {
        let error = sqlx::query("UPDATE media_entities SET locked_fields=$2 WHERE id=$1")
            .bind(scan.entity_id)
            .bind(bad)
            .execute(&pool)
            .await
            .unwrap_err();
        assert_eq!(
            error.as_database_error().and_then(|e| e.constraint()),
            Some("media_entities_locked_fields_strings")
        );
    }
    // An invalid PostgreSQL text value at the last step must roll back
    // the preceding content invalidation and target change too.
    assert!(
        scan.apply_scan(
            &pool,
            items::ScanUpdate {
                display_name: Some("blocked\0title".into()),
                replace_content: true,
                ..stale_target()
            }
        )
        .await
        .is_err()
    );
    let after = items::get_by_id(&pool, strm_id).await.unwrap().unwrap();
    assert_eq!(after.content_revision, snapshot.content_revision);
    assert_eq!(after.strm_target, snapshot.strm_target);
    assert!(after.video_codec.is_some());
    assert_eq!(after.chapters, movie.chapters);
    assert_eq!(
        (
            after.intro_start_ticks,
            after.intro_end_ticks,
            after.credits_start_ticks
        ),
        (Some(10), Some(20), Some(90))
    );
    // After A -> B -> A the path and target both match the stale snapshot.
    // Only the content revision distinguishes this result from a fresh one.
    for target in [
        Some("https://example.test/other"),
        snapshot.strm_target.as_deref(),
    ] {
        items::replace_media_content(&pool, strm_id, target)
            .await
            .unwrap();
    }
    let restored = items::get_by_id(&pool, strm_id).await.unwrap().unwrap();
    assert_eq!(restored.strm_target, snapshot.strm_target);
    assert_eq!(restored.chapters, json!([]));
    assert_eq!(
        (
            restored.intro_start_ticks,
            restored.intro_end_ticks,
            restored.credits_start_ticks
        ),
        (None, None, None)
    );
    assert_eq!(restored.content_revision, snapshot.content_revision + 2);
    assert!(
        scan.apply_scan(&pool, stale_target())
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        !items::persist_probed_media(&pool, &snapshot, &fields)
            .await
            .unwrap()
    );
    assert!(
        items::persist_probed_media(&pool, &restored, &fields)
            .await
            .unwrap()
    );

    // A delayed result cannot repopulate facts after a same-path replacement,
    // even if the file or stream target subsequently reverts to its old value.
    let previous = items::get_by_id(&pool, id).await.unwrap().unwrap();
    items::replace_media_content(&pool, id, None).await.unwrap();
    assert!(
        !items::persist_probed_media(&pool, &previous, &fields)
            .await
            .unwrap()
    );
    let observed = items::get_by_id(&pool, id).await.unwrap().unwrap();
    assert_eq!(observed.content_revision, previous.content_revision + 1);
    let stale = items::edit_media_streams(&pool, &previous, |_| -> emby_db::DbResult<()> {
        panic!("an old subtitle edit must not be applied to replacement media")
    })
    .await;
    assert!(matches!(stale, Err(emby_db::DbError::Conflict(_))));
    assert!(observed.video_codec.is_none());
    let (probe, upload, deletion) = tokio::join!(
        items::persist_probed_media(&pool, &observed, &fields),
        items::edit_media_streams(&pool, &observed, |streams| -> emby_db::DbResult<_> {
            streams.push(json!({
                "Type": "Subtitle", "Index": 2, "IsExternal": true, "Path": "upload.srt"
            }));
            Ok(())
        }),
        items::edit_media_streams(&pool, &observed, |streams| -> emby_db::DbResult<_> {
            streams.retain(|stream| stream["Path"] != "sidecar.srt");
            Ok(())
        }),
    );
    assert!(probe.unwrap());
    upload.unwrap();
    deletion.unwrap();
    let row = items::get_by_id(&pool, id).await.unwrap().unwrap();
    assert_eq!(row.media_streams.as_array().unwrap().len(), 2);
    assert_eq!(row.media_streams[0]["Type"], "Video");
    assert_eq!(row.media_streams[1]["Path"], "upload.srt");
    assert_eq!(row.media_sources[0]["MediaStreams"], row.media_streams);
    // An identical observation is current (and can still publish a sidecar),
    // but must not rewrite the row or advance DateModified.
    let version_xmin = async || {
        sqlx::query_scalar::<_, String>("SELECT xmin::text FROM media_versions WHERE id = $1")
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap()
    };
    let original_xmin = version_xmin().await;
    assert!(
        items::persist_probed_media(&pool, &row, &fields)
            .await
            .unwrap()
    );
    assert_eq!(version_xmin().await, original_xmin);
    let mut stale = row;
    stale.strm_target = Some("https://example.invalid/other".into());
    assert!(
        !items::persist_probed_media(&pool, &stale, &fields)
            .await
            .unwrap()
    );
    assert_eq!(version_xmin().await, original_xmin);
    shared_subtitle_file_survives_until_last_reference(&pool, lib_id).await;
    emby_db::repo::libraries::delete(&pool, lib_id)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn directory_rename_escapes_like_wildcards_and_chapter_marker_updates_preserve_existing_images()
 {
    use emby_db::models::ScrapeQueueItem;
    use emby_db::repo::{items, scrape_tracking};

    let pool = test_pool().await;
    let lib_id =
        crate::common::insert_test_library(&pool, &format!("Rename {}", Uuid::new_v4()), "tvshows")
            .await;
    let mut episode = empty_media_insert("S01E01".into(), "Episode", lib_id);
    episode.path = Some("/media/Show_1/S01E01.mkv".into());
    episode.source_group = Some("/media/Show_1".into());
    episode.media_streams = json!([
        {"Type": "Subtitle", "IsExternal": true, "Path": "/media/Show_1/S01E01.zh.srt"},
        {"Type": "Subtitle", "IsExternal": true, "Path": "/media/Show_10/shared.srt"},
        {"Type": "Subtitle", "IsExternal": true, "LinlangManaged": true, "Path": "/media/Show_1/data/subtitles/upload.srt"},
        {"Type": "Subtitle", "IsExternal": false, "Path": "/media/Show_1/embedded.srt"}
    ]);
    episode.media_sources = json!([{"Path": episode.path, "MediaStreams": episode.media_streams}]);
    let id = items::insert(&pool, &episode).await.unwrap();
    let mut sibling = empty_media_insert("Sibling".into(), "Episode", lib_id);
    sibling.path = Some("/media/ShowA1/S01E01.mkv".into());
    sibling.source_group = Some("/media/ShowA1".into());
    sibling.date_modified = Some(chrono::DateTime::UNIX_EPOCH);
    let sibling_id = items::insert(&pool, &sibling).await.unwrap();
    let queued = ScrapeQueueItem {
        item_id: id,
        library_id: lib_id,
        item_type: episode.item_type.clone(),
        name: episode.name.clone(),
        media_path: episode.path.clone(),
        observed_version_path: episode.path.clone(),
        nfo_path: Some("/media/Show_1/S01E01.nfo".into()),
        image_paths: vec![
            "/media/Show_1/poster.jpg".into(),
            "/media/ShowA1/shared.jpg".into(),
        ],
        ..Default::default()
    };
    assert_eq!(
        scrape_tracking::enqueue_scan_scrapes(&pool, &[queued])
            .await
            .unwrap()
            .0,
        1
    );

    let conflict = items::migrate_renamed_directory_paths_in_roots(
        &pool,
        lib_id,
        "/media/Show_1",
        "/media/ShowA1",
    )
    .await
    .unwrap();
    assert!(conflict.conflicted);
    assert!(conflict.affected_ids.is_empty());
    assert_eq!(
        items::get_by_id(&pool, id).await.unwrap().unwrap().path,
        episode.path
    );

    let outcome = items::migrate_renamed_directory_paths_in_roots(
        &pool,
        lib_id,
        "/media/Show_1",
        "/media/Show_1_Renamed",
    )
    .await
    .unwrap();
    assert_eq!(outcome.migrated_count, 1);
    assert_eq!(outcome.affected_ids, vec![id]);
    assert!(!outcome.conflicted);
    let missing = items::migrate_renamed_directory_paths_in_roots(
        &pool,
        lib_id,
        "/media/Show_1",
        "/media/missing",
    )
    .await
    .unwrap();
    assert_eq!(missing, items::RenamedPathOutcome::default());
    let untouched = items::get_by_id(&pool, sibling_id).await.unwrap().unwrap();
    assert_eq!(untouched.path, sibling.path);
    assert_eq!(untouched.date_modified, sibling.date_modified);

    let renamed = items::get_by_id(&pool, id).await.unwrap().unwrap();
    let target = "/media/Show_1_Renamed/S01E01.mkv";
    assert_eq!(renamed.path.as_deref(), Some(target));
    assert_eq!(renamed.media_sources[0]["Path"], target);
    assert_eq!(
        renamed.media_streams[0]["Path"],
        "/media/Show_1_Renamed/S01E01.zh.srt"
    );
    assert_eq!(
        renamed.media_streams[1]["Path"],
        "/media/Show_10/shared.srt"
    );
    for index in [2, 3] {
        assert_eq!(renamed.media_streams[index], episode.media_streams[index]);
    }
    assert_eq!(
        renamed.media_sources[0]["MediaStreams"],
        renamed.media_streams
    );
    let presentation_group: String = sqlx::query_scalar(
        "SELECT p.source_group FROM media_versions v
         JOIN media_presentations p ON p.id = v.presentation_id WHERE v.id = $1",
    )
    .bind(id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(presentation_group, "/media/Show_1_Renamed");
    let (media, nfo, images): (String, String, Value) = sqlx::query_as(
        "SELECT media_path, nfo_path, image_paths FROM metadata_scrape_queue WHERE version_id = $1",
    )
    .bind(id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(media, target);
    assert_eq!(nfo, "/media/Show_1_Renamed/S01E01.nfo");
    assert_eq!(
        images,
        json!([
            "/media/Show_1_Renamed/poster.jpg",
            "/media/ShowA1/shared.jpg"
        ])
    );

    items::update_chapters(
        &pool,
        id,
        &json!([
            {"StartPositionTicks": 10, "MarkerType": "IntroStart"},
            {"StartPositionTicks": 20, "MarkerType": "IntroEnd"},
            {"StartPositionTicks": 90, "MarkerType": "CreditsStart"}
        ]),
    )
    .await
    .unwrap();
    items::mark_chapters_probed_empty(&pool, id, renamed.content_revision)
        .await
        .unwrap();
    let empty = items::get_by_id(&pool, id).await.unwrap().unwrap();
    assert_eq!(empty.extra_data["ChaptersProbedEmpty"], true);
    items::mark_chapters_probed_empty(&pool, id, renamed.content_revision)
        .await
        .unwrap();
    let repeated = items::get_by_id(&pool, id).await.unwrap().unwrap();
    assert_eq!(repeated.date_modified, empty.date_modified);
    let image = json!({"StartPositionTicks": 0, "MarkerType": "Chapter", "ImageTag": "tag", "ImagePath": "preview.jpg"});
    assert!(
        items::merge_chapter_images(
            &pool,
            id,
            empty.content_revision,
            std::slice::from_ref(&image)
        )
        .await
        .unwrap()
    );
    let merged = items::get_by_id(&pool, id).await.unwrap().unwrap();
    assert!(merged.extra_data.get("ChaptersProbedEmpty").is_none());
    assert_eq!(merged.chapters[1]["MarkerType"], "IntroStart");
    assert_eq!(merged.chapters[2]["MarkerType"], "IntroEnd");
    assert_eq!(merged.chapters[3]["MarkerType"], "CreditsStart");

    assert!(
        items::merge_intro_markers(&pool, id, merged.content_revision, Some((11, 21)), Some(91))
            .await
            .unwrap()
    );
    let updated = items::get_by_id(&pool, id).await.unwrap().unwrap();
    assert_eq!(updated.chapters.as_array().unwrap().len(), 4);
    assert_eq!(updated.chapters[0]["ImageTag"], "tag");
    assert_eq!(updated.chapters[0]["ImagePath"], "preview.jpg");
    assert_eq!(updated.chapters[1]["StartPositionTicks"], 11);
    assert_eq!(updated.chapters[2]["StartPositionTicks"], 21);
    assert_eq!(updated.chapters[3]["StartPositionTicks"], 91);
    assert_eq!(updated.intro_start_ticks, Some(11));
    assert_eq!(updated.intro_end_ticks, Some(21));
    assert_eq!(updated.credits_start_ticks, Some(91));

    // A season with a new episode may be fingerprinted again. When only one
    // marker is found this time, retain the other marker and chapter images.
    let rev = updated.content_revision;
    assert!(
        items::merge_intro_markers(&pool, id, rev, None, Some(92))
            .await
            .unwrap()
    );
    let credits_only = items::get_by_id(&pool, id).await.unwrap().unwrap();
    assert_eq!(credits_only.intro_start_ticks, Some(11));
    assert_eq!(credits_only.intro_end_ticks, Some(21));
    assert_eq!(credits_only.chapters[2]["StartPositionTicks"], 21);
    assert!(
        items::merge_intro_markers(&pool, id, rev, Some((12, 22)), None)
            .await
            .unwrap()
    );
    let intro_only = items::get_by_id(&pool, id).await.unwrap().unwrap();
    assert_eq!(intro_only.credits_start_ticks, Some(92));
    assert_eq!(intro_only.chapters[3]["StartPositionTicks"], 92);
    assert_eq!(intro_only.chapters[0]["ImageTag"], "tag");
    let stamp = || {
        sqlx::query_scalar::<_, i64>("SELECT xmin::text::bigint FROM media_versions WHERE id=$1")
            .bind(id)
            .fetch_one(&pool)
    };
    let stable = stamp().await.unwrap();
    assert!(
        !items::merge_intro_markers(&pool, id, rev, Some((12, 22)), Some(92))
            .await
            .unwrap()
    );
    assert!(
        !items::merge_chapter_images(&pool, id, rev, std::slice::from_ref(&image))
            .await
            .unwrap()
    );
    assert_eq!(stamp().await.unwrap(), stable);

    // A worker that probed before the source changed cannot publish its results.
    items::replace_media_content(&pool, id, None).await.unwrap();
    assert!(
        !items::merge_chapter_images(&pool, id, updated.content_revision, &[image])
            .await
            .unwrap()
    );
    assert!(
        !items::merge_intro_markers(&pool, id, updated.content_revision, Some((31, 41)), None)
            .await
            .unwrap()
    );
    items::mark_chapters_probed_empty(&pool, id, updated.content_revision)
        .await
        .unwrap();
    let current = items::get_by_id(&pool, id).await.unwrap().unwrap();
    assert_ne!(current.content_revision, updated.content_revision);
    assert!(current.extra_data.get("ChaptersProbedEmpty").is_none());
    assert_eq!(current.chapters, json!([]));
    assert_eq!(
        (
            current.intro_start_ticks,
            current.intro_end_ticks,
            current.credits_start_ticks
        ),
        (None, None, None)
    );

    let damaged = json!({"unexpected": true});
    sqlx::query("UPDATE media_versions SET chapters = $2 WHERE id = $1")
        .bind(id)
        .bind(&damaged)
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        items::merge_chapter_images(&pool, id, current.content_revision, &[])
            .await
            .is_err()
    );
    assert!(
        items::merge_intro_markers(&pool, id, current.content_revision, None, Some(90))
            .await
            .is_err()
    );
    assert_eq!(
        items::get_by_id(&pool, id).await.unwrap().unwrap().chapters,
        damaged
    );

    secondary_folder_move_keeps_shared_artwork_and_queue(&pool, lib_id)
        .await
        .unwrap();
    emby_db::repo::libraries::delete(&pool, lib_id)
        .await
        .unwrap();
}

/// The primary series folder is on another mount. Only the images and
/// queued companions refer to the folder being moved.
async fn secondary_folder_move_keeps_shared_artwork_and_queue(
    pool: &sqlx::PgPool,
    library: i64,
) -> anyhow::Result<()> {
    use emby_db::models::ScrapeQueueItem;
    use emby_db::repo::{images, items, libraries, scrape_tracking};
    let other =
        crate::common::insert_test_library(pool, &Uuid::new_v4().to_string(), "tvshows").await;
    sqlx::query("UPDATE libraries SET paths = $2 WHERE id = $1")
        .bind(library)
        .bind(json!(["/media", "/primary", "/second_100%", "/renamed"]))
        .execute(pool)
        .await?;
    let mut runs = Vec::new();
    for lib in [library, other] {
        let mut show = empty_media_insert("Split Show".into(), "Series", lib);
        show.path = Some("/primary/Split".into());
        show.is_folder = true;
        show.is_synthetic = true;
        let id = items::insert(pool, &show).await?;
        let owner = items::entity_id_for_version(pool, id).await?.unwrap();
        let paths = [
            "/second_100%/Split/fanart1.jpg",
            "/cache/images/blobs/managed.jpg",
            "/second_100%2/Split/fanart.jpg",
            "/second_100%/Split/fanart.jpg",
        ];
        for (index, path) in paths.iter().enumerate() {
            images::upsert_owner_image(
                pool,
                "Entity",
                owner,
                "Backdrop",
                index as i32,
                path,
                &format!("tag{index}"),
                None,
                None,
                100,
                "jpg",
            )
            .await?;
        }
        let before = images::list_owner_images_ordered(pool, "Entity", owner).await?;
        let job = ScrapeQueueItem {
            item_id: id,
            library_id: lib,
            item_type: show.item_type,
            name: show.name,
            observed_version_path: show.path.clone(),
            media_path: show.path,
            nfo_path: Some("/primary/Split/tvshow.nfo".into()),
            image_paths: paths.into_iter().map(String::from).collect(),
            ..Default::default()
        };
        assert_eq!(
            scrape_tracking::enqueue_scan_scrapes(pool, std::slice::from_ref(&job))
                .await?
                .0,
            1
        );
        runs.push((owner, job, before));
    }
    let moved = items::migrate_renamed_directory_paths_in_roots(
        pool,
        library,
        "/second_100%/",
        "/renamed/",
    )
    .await?;
    assert_eq!(moved.migrated_count, 0);
    assert!(!moved.conflicted);
    for (owner, job, before) in runs {
        let queued = scrape_tracking::due_scrape_queue_item_with_snapshot(pool, job.item_id)
            .await?
            .unwrap()
            .0;
        assert_eq!(queued.media_path, job.media_path);
        assert_eq!(queued.nfo_path, job.nfo_path);
        let after = images::list_owner_images_ordered(pool, "Entity", owner).await?;
        assert_eq!(after.len(), before.len());
        for (index, (old, new)) in before.into_iter().zip(after).enumerate() {
            let path = if job.library_id == library && matches!(index, 0 | 3) {
                old.path.replacen("/second_100%/", "/renamed/", 1)
            } else {
                old.path
            };
            assert_eq!(queued.image_paths[index], path);
            assert_eq!(new.path, path);
            assert_eq!(
                (new.id, new.image_index, new.tag),
                (old.id, old.image_index, old.tag)
            );
        }
    }
    libraries::delete(pool, other).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn directory_rename_allows_mixed_scrape_queue_upsert() -> anyhow::Result<()> {
    check_mixed_scrape_queue_upsert(ExistingQueueRow::LowerId).await
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn directory_rename_revisits_lower_id_insert_after_waiting_on_higher_id() -> anyhow::Result<()>
{
    check_mixed_scrape_queue_upsert(ExistingQueueRow::HigherId).await
}

enum ExistingQueueRow {
    LowerId,
    HigherId,
}

async fn check_mixed_scrape_queue_upsert(existing_row: ExistingQueueRow) -> anyhow::Result<()> {
    use emby_db::models::ScrapeQueueItem;
    use emby_db::repo::{items, scrape_tracking};

    let pool = crate::common::test_pool_with_size(2).await;
    let lib_id = crate::common::insert_test_library(
        &pool,
        &format!("Rename queue {}", Uuid::new_v4()),
        "movies",
    )
    .await;
    sqlx::query("UPDATE libraries SET paths = $2 WHERE id = $1")
        .bind(lib_id)
        .bind(json!(["/before", "/after"]))
        .execute(&pool)
        .await?;
    let mut movie = empty_media_insert("Movie".into(), "Movie", lib_id);
    movie.source_group = Some("/before".into());
    movie.path = Some("/before/a.mkv".into());
    let a = items::insert(&pool, &movie).await?;
    movie.path = Some("/before/b.mkv".into());
    let b = items::insert(&pool, &movie).await?;
    assert!(a < b);
    let existing_id = match existing_row {
        ExistingQueueRow::LowerId => a,
        ExistingQueueRow::HigherId => b,
    };
    let existing = ScrapeQueueItem {
        item_id: existing_id,
        library_id: lib_id,
        item_type: movie.item_type,
        name: movie.name,
        observed_version_path: None,
        ..Default::default()
    };
    assert_eq!(
        scrape_tracking::enqueue_scan_scrapes(&pool, &[existing])
            .await?
            .0,
        1
    );

    let upsert = || {
        sqlx::query(
            "INSERT INTO metadata_scrape_queue
                (version_id, observed_type, name, media_path, nfo_path, image_paths)
             SELECT id, 'Movie', 'Rescan', path,
                    replace(path, '.mkv', '.nfo'), jsonb_build_array(replace(path, '.mkv', '.jpg'))
             FROM media_versions WHERE id IN ($1, $2) ORDER BY id
             ON CONFLICT (version_id) DO UPDATE SET media_path = EXCLUDED.media_path,
                 nfo_path = EXCLUDED.nfo_path, image_paths = EXCLUDED.image_paths",
        )
        .bind(a)
        .bind(b)
    };
    let mut batch = pool.begin().await?;
    if existing_id == b {
        // Insert A and update B before rename starts. A stays invisible
        // until we observe rename waiting on B.
        assert_eq!(upsert().execute(&mut *batch).await?.rows_affected(), 2);
    }
    // For existing A, simulate the conflict lock before inserting B.
    let pid = sqlx::query_scalar(
        "SELECT pg_backend_pid() FROM metadata_scrape_queue WHERE version_id = $1 FOR NO KEY UPDATE",
    )
    .bind(existing_id)
    .fetch_one(&mut *batch)
    .await?;
    let (renamed, enqueued) = tokio::join!(
        items::migrate_renamed_directory_paths_in_roots(&pool, lib_id, "/before", "/after"),
        async {
            let (_, query) = crate::common::wait_for_blocked_query(&mut batch, pid).await?;
            assert!(query.contains("metadata_scrape_queue"), "{query}");
            if existing_id == a {
                // B's FK check needs KEY SHARE while rename holds both versions.
                assert_eq!(upsert().execute(&mut *batch).await?.rows_affected(), 2);
            }
            batch.commit().await?;
            anyhow::Ok(())
        },
    );
    enqueued?;
    let outcome = renamed?;
    assert!(!outcome.conflicted);
    assert_eq!(outcome.affected_ids, vec![a, b]);
    for (id, stem) in [(a, "a"), (b, "b")] {
        let (path, group, media, nfo, images): (String, String, String, String, Value) =
            sqlx::query_as(
                "SELECT v.path, p.source_group, q.media_path, q.nfo_path, q.image_paths
             FROM media_versions v JOIN media_presentations p ON p.id = v.presentation_id
             JOIN metadata_scrape_queue q ON q.version_id = v.id WHERE v.id = $1",
            )
            .bind(id)
            .fetch_one(&pool)
            .await?;
        assert_eq!(path, format!("/after/{stem}.mkv"));
        assert_eq!(group, "/after");
        assert_eq!(media, path);
        assert_eq!(nfo, format!("/after/{stem}.nfo"));
        assert_eq!(images, json!([format!("/after/{stem}.jpg")]));
    }
    emby_db::repo::libraries::delete(&pool, lib_id).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn overlapping_directory_rename_stages_paths_and_keeps_file_conflicts_atomic() {
    use emby_db::repo::items;

    let pool = test_pool().await;
    let lib_id =
        crate::common::insert_test_library(&pool, &format!("Overlap {}", Uuid::new_v4()), "movies")
            .await;
    let dir = r"/media/100%\Movies";
    let nested = format!("{dir}/nested");
    let mut movie = empty_media_insert("Movie".into(), "Movie", lib_id);
    movie.path = Some(format!("{dir}/file.mkv"));
    let first = items::insert(&pool, &movie).await.unwrap();
    let next_path = format!("{nested}/file.mkv");
    movie.path = Some(next_path.clone());
    let second = items::insert(&pool, &movie).await.unwrap();

    let moved = items::migrate_renamed_directory_paths_in_roots(&pool, lib_id, dir, &nested)
        .await
        .unwrap();
    assert_eq!(moved.affected_ids, vec![first, second]);
    let last_path = format!("{nested}/nested/file.mkv");
    let conflict = items::migrate_renamed_file_path_in_roots(&pool, lib_id, &next_path, &last_path)
        .await
        .unwrap();
    assert!(conflict.conflicted);
    assert_eq!(
        items::get_by_id(&pool, second).await.unwrap().unwrap().path,
        Some(last_path)
    );
    let file =
        items::migrate_renamed_file_path_in_roots(&pool, lib_id, &next_path, "/media/new.MP4")
            .await
            .unwrap();
    assert_eq!(file.affected_ids, vec![first]);
    let renamed = items::get_by_id(&pool, first).await.unwrap().unwrap();
    assert_eq!(renamed.container.as_deref(), Some("mp4"));
    assert_eq!(renamed.path.as_deref(), Some("/media/new.MP4"));
    emby_db::repo::libraries::delete(&pool, lib_id)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn concurrent_target_claim_rolls_back_entire_directory_rename() {
    use emby_db::repo::items;

    let pool = test_pool().await;
    let lib_id = crate::common::insert_test_library(
        &pool,
        &format!("Rename race {}", Uuid::new_v4()),
        "movies",
    )
    .await;
    sqlx::query("UPDATE libraries SET paths = $2 WHERE id = $1")
        .bind(lib_id)
        .bind(json!(["/before", "/after"]))
        .execute(&pool)
        .await
        .unwrap();
    let mut movie = empty_media_insert("Movie".into(), "Movie", lib_id);
    movie.path = Some("/before/a.mkv".into());
    let a = items::insert(&pool, &movie).await.unwrap();
    movie.path = Some("/before/b.mkv".into());
    let b = items::insert(&pool, &movie).await.unwrap();
    movie.path = Some("/elsewhere.mkv".into());
    let other = items::insert(&pool, &movie).await.unwrap();

    // An uncommitted target is invisible to the conflict check. The unique
    // index must catch it after the first path has already been rewritten.
    let mut writer = pool.begin().await.unwrap();
    let pid = sqlx::query_scalar(
        "UPDATE media_versions SET path = '/after/b.mkv' WHERE id = $1 RETURNING pg_backend_pid()",
    )
    .bind(other)
    .fetch_one(&mut *writer)
    .await
    .unwrap();
    let (renamed, ()) = tokio::join!(
        items::migrate_renamed_directory_paths_in_roots(&pool, lib_id, "/before", "/after"),
        async {
            crate::common::wait_for_blocked_query(&mut writer, pid)
                .await
                .unwrap();
            writer.commit().await.unwrap();
        },
    );
    let outcome = renamed.unwrap();
    assert!(outcome.conflicted);
    assert_eq!(outcome.migrated_count, 0);
    assert!(outcome.affected_ids.is_empty());
    for (id, path) in [
        (a, "/before/a.mkv"),
        (b, "/before/b.mkv"),
        (other, "/after/b.mkv"),
    ] {
        assert_eq!(
            items::get_by_id(&pool, id)
                .await
                .unwrap()
                .unwrap()
                .path
                .as_deref(),
            Some(path)
        );
    }
    emby_db::repo::libraries::delete(&pool, lib_id)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn title_rebind_is_atomic_and_identification_respects_field_locks() -> anyhow::Result<()> {
    use crate::common::{insert_test_library, insert_test_series_and_episodes, unique_tmdb_id};
    use anyhow::Context;
    use emby_db::repo::{items, items::MediaItemUpdate, libraries};

    let pool = test_pool().await;
    let suffix = Uuid::new_v4().to_string();
    let library = insert_test_library(&pool, &suffix, "mixed").await;
    let old =
        json!({"Tmdb": unique_tmdb_id().to_string(), "Imdb": format!("tt{}", unique_tmdb_id())});
    let mut movie = empty_media_insert("Film".into(), "Movie", library);
    movie.provider_ids = old.clone();
    movie.source_group = Some("first".into());
    movie.production_year = Some(2022);
    movie.extra_data = json!({"ParsedName": "Film"});
    movie.tmdb_collection_id = Some("731".into());
    movie.tmdb_collection_name = Some("Old collection".into());
    let (first, original, _) = items::insert_with_status(&pool, &movie).await?;
    movie.path = Some(format!("/{suffix}/first/Film-4k.mkv"));
    let sibling = items::insert(&pool, &movie).await?;
    movie.source_group = Some("other".into());
    movie.path = Some(format!("/{suffix}/other/Film.mkv"));
    let other = items::insert(&pool, &movie).await?;

    let binding = |ids: Value| MediaItemUpdate {
        provider_ids: Some(ids),
        replace_provider_ids: true,
        ..Default::default()
    };
    let observe = |id: i64| {
        let pool = pool.clone();
        async move {
            let row = items::get_by_id(&pool, id).await?.context("row")?;
            emby_db::repo::scrape_tracking::ObservedScrapeIdentity::from_row(&row)
                .map_err(anyhow::Error::from)
        }
    };
    let observed_first = observe(first).await?;
    for ids in [json!({}), json!({"TmdbSeries": "123"})] {
        assert!(matches!(
            binding(ids)
                .bind_scraped_if_unchanged(&pool, &observed_first, true)
                .await,
            Err(emby_db::DbError::ValidationError(_))
        ));
    }
    // Confirming the same work must preserve aliases of other presentations.
    binding(json!({"Tmdb": old["Tmdb"]}))
        .bind_scraped_if_unchanged(&pool, &observed_first, true)
        .await?
        .context("same work bind")?;
    let observed_first = observe(first).await?;
    let new = json!({"Tmdb": unique_tmdb_id().to_string()});
    // Malformed field locks fail closed at validation before touching the entity.
    let invalid_locks = MediaItemUpdate {
        locked_fields: Some(json!([42])),
        ..binding(new.clone())
    };
    assert!(matches!(
        invalid_locks
            .bind_scraped_if_unchanged(&pool, &observed_first, true)
            .await,
        Err(emby_db::DbError::ValidationError(_))
    ));
    // A PostgreSQL write error fails after the provisional split and binding.
    let invalid = MediaItemUpdate {
        name: Some("bad\0name".into()),
        ..binding(new.clone())
    };
    let error = invalid
        .bind_scraped_if_unchanged(&pool, &observed_first, true)
        .await
        .err()
        .context("invalid utf8 nul byte in title")?;
    assert_eq!(error.sqlstate_code().as_deref(), Some("22021"));
    let before = items::get_by_id(&pool, first).await?.context("source")?;
    assert_eq!(before.entity_id, original);
    assert_eq!(before.provider_ids, old);
    assert_eq!(before.tmdb_collection_id, movie.tmdb_collection_id);

    let rebound = binding(new.clone())
        .bind_scraped_if_unchanged(&pool, &observed_first, true)
        .await?
        .context("rebound")?;
    assert_ne!(rebound.write.entity_id, original);
    let peer = items::get_by_id(&pool, sibling).await?.context("sibling")?;
    assert_eq!(peer.entity_id, rebound.write.entity_id);
    assert_eq!(peer.presentation_id, before.presentation_id);
    assert_eq!(peer.provider_ids, new);
    assert_eq!(peer.production_year, movie.production_year);
    assert_eq!(peer.extra_data["ParsedName"], "Film");
    assert_eq!(peer.tmdb_collection_id, None);
    assert_eq!(
        items::get_provider_ids_for_version(&pool, other).await?,
        Some(old)
    );
    // A new provider need not conflict with a previous one to reset a stale collection.
    let observed_other = observe(other).await?;
    binding(json!({"Tvdb": unique_tmdb_id().to_string()}))
        .bind_scraped_if_unchanged(&pool, &observed_other, true)
        .await?
        .context("other bind")?;
    let moved = items::get_by_id(&pool, other).await?.context("other")?;
    assert_eq!(moved.entity_id, original);
    assert_eq!(
        (moved.tmdb_collection_id, moved.tmdb_collection_name),
        (None, None)
    );

    let (show, children) = insert_test_series_and_episodes(
        &pool,
        library,
        &suffix,
        unique_tmdb_id(),
        100,
        &[(1, 1, "locked"), (1, 2, "free")],
    )
    .await;
    let child_ids = json!({"Tmdb": unique_tmdb_id().to_string()});
    let lock = MediaItemUpdate {
        locked_fields: Some(json!(["Overview"])),
        ..binding(child_ids.clone())
    };
    items::update_metadata(&pool, children[0], &lock).await?;
    assert!(
        items::apply_manual_identification_with_transfer(&pool, children[0], &new)
            .await?
            .is_none()
    );
    assert_eq!(
        items::apply_manual_identification_with_transfer(&pool, show, &new)
            .await?
            .map(|o| (o.version_id, o.unlocked_descendant_ids)),
        Some((show, vec![children[1]]))
    );
    assert_eq!(
        items::get_provider_ids_for_version(&pool, children[0]).await?,
        Some(child_ids)
    );
    libraries::delete(&pool, library).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn canonical_redirect_locks_destination_versions_before_primary_edit() -> anyhow::Result<()> {
    use crate::common::{insert_test_library, test_pool_with_size, wait_for_blocked_query};
    use emby_db::repo::{items, libraries};

    let pool = test_pool_with_size(3).await;
    let suffix = Uuid::new_v4();
    let library = insert_test_library(&pool, &format!("redirect-{suffix}"), "movies").await;
    let mut movie = empty_media_insert("Destination".into(), "Movie", library);
    movie.source_group = Some("destination".into());
    movie.path = Some(format!("/{suffix}/primary.mkv"));
    let (primary, entity, _) = items::insert_with_status(&pool, &movie).await?;
    movie.path = Some(format!("/{suffix}/sibling.mkv"));
    let sibling = items::insert(&pool, &movie).await?;
    let identity = items::MediaItemUpdate {
        provider_ids: Some(json!({"Tmdb": suffix.to_string()})),
        ..Default::default()
    };
    items::update_metadata(&pool, primary, &identity).await?;
    movie.source_group = None;
    movie.path = Some(format!("/{suffix}/source.mkv"));
    let source = items::insert(&pool, &movie).await?;

    // Stop on the second destination file. The redirect must have locked
    // the item and first file in order before reaching this one.
    let mut barrier = pool.begin().await?;
    let pid =
        sqlx::query_scalar("SELECT pg_backend_pid() FROM media_versions WHERE id=$1 FOR UPDATE")
            .bind(sibling)
            .fetch_one(&mut *barrier)
            .await?;
    let (redirect, edit) = tokio::join!(items::update_metadata(&pool, source, &identity), async {
        let (writer, query) = wait_for_blocked_query(&mut barrier, pid).await?;
        assert!(query.contains("media_versions"), "{query}");
        let unlocked_item: Option<i64> =
            sqlx::query_scalar("SELECT id FROM media_entities WHERE id=$1 FOR UPDATE SKIP LOCKED")
                .bind(entity)
                .fetch_optional(&mut *barrier)
                .await?;
        assert_eq!(unlocked_item, None);
        let unpinned: Option<i64> =
            sqlx::query_scalar("SELECT id FROM libraries WHERE id=$1 FOR UPDATE SKIP LOCKED")
                .bind(library)
                .fetch_optional(&mut *barrier)
                .await?;
        assert_eq!(unpinned, None);
        let unlocked: Vec<i64> = sqlx::query_scalar(
            "SELECT id FROM media_versions WHERE id = ANY($1) FOR NO KEY UPDATE SKIP LOCKED",
        )
        .bind(vec![primary])
        .fetch_all(&mut *barrier)
        .await?;
        assert!(
            unlocked.is_empty(),
            "unlocked destination versions: {unlocked:?}"
        );
        let title = items::MediaItemUpdate {
            name: Some("Edited primary".into()),
            ..Default::default()
        };
        let (edited, released) =
            tokio::join!(items::update_metadata(&pool, primary, &title), async {
                let (_, query) = wait_for_blocked_query(&mut barrier, writer).await?;
                assert!(
                    query.contains("media_entities") && query.contains("FOR NO KEY UPDATE"),
                    "{query}"
                );
                barrier.commit().await?;
                anyhow::Ok(())
            });
        released?;
        anyhow::Ok(edited?)
    });
    assert_eq!(redirect?, source);
    assert_eq!(edit?, primary);
    let moved = items::get_by_id(&pool, source).await?.unwrap();
    assert_eq!(moved.entity_id, entity);
    assert_eq!(moved.name, "Edited primary");
    libraries::delete(&pool, library).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn ordinary_sibling_insert_pins_library_before_presentation() -> anyhow::Result<()> {
    use crate::common::{insert_test_library, test_pool_with_size, wait_for_blocked_query};
    use emby_db::error::DbError;
    use emby_db::repo::{items, libraries};

    let pool = test_pool_with_size(3).await;
    let suffix = Uuid::new_v4();
    let library = insert_test_library(&pool, &format!("sibling-{suffix}"), "movies").await;
    let mut row = empty_media_insert("Sibling".into(), "Movie", library);
    row.source_group = Some("directory".into());
    row.path = Some(format!("/{suffix}/first.mkv"));
    let (_, entity, _) = items::insert_with_status(&pool, &row).await?;
    row.path = Some(format!("/{suffix}/second.mkv"));
    let mut barrier = pool.begin().await?;
    let pid = sqlx::query_scalar(
        "SELECT pg_backend_pid() FROM media_presentations WHERE entity_id=$1 FOR UPDATE",
    )
    .bind(entity)
    .fetch_one(&mut *barrier)
    .await?;
    let (inserted, deleted) = tokio::join!(items::insert_with_status(&pool, &row), async {
        let (writer, query) = wait_for_blocked_query(&mut barrier, pid).await?;
        assert!(query.contains("media_presentations"), "{query}");
        sqlx::query("SELECT id FROM libraries WHERE id=$1 FOR NO KEY UPDATE NOWAIT")
            .bind(library)
            .fetch_one(&pool)
            .await?;
        let (delete, release) = tokio::join!(libraries::delete(&pool, library), async {
            let (_, query) = wait_for_blocked_query(&mut barrier, writer).await?;
            assert!(
                query.contains("libraries") && query.contains("FOR UPDATE"),
                "{query}"
            );
            barrier.commit().await?;
            anyhow::Ok(())
        });
        release?;
        delete?;
        anyhow::Ok(())
    });
    let (version, owner, created) = inserted?;
    deleted?;
    assert_eq!(owner, entity);
    assert!(!created);
    assert!(items::get_by_id(&pool, version).await?.is_none());
    assert!(matches!(
        items::insert(&pool, &row).await,
        Err(DbError::NotFound(_))
    ));
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn mixed_enqueue_waits_for_version_delete_before_touching_queue() -> anyhow::Result<()> {
    use crate::common::{insert_test_library, test_pool_with_size, wait_for_blocked_query};
    use emby_db::{
        models::ScrapeQueueItem,
        repo::{items, libraries, scrape_tracking},
    };

    let pool = test_pool_with_size(3).await;
    let suffix = Uuid::new_v4();
    let library = insert_test_library(&pool, &format!("queue-delete-{suffix}"), "movies").await;
    let mut movie = empty_media_insert("Movie".into(), "Movie", library);
    movie.source_group = Some("directory".into());
    movie.path = Some(format!("/{suffix}/a.mkv"));
    let (a, entity, _) = items::insert_with_status(&pool, &movie).await?;
    movie.path = Some(format!("/{suffix}/b.mkv"));
    let b = items::insert(&pool, &movie).await?;
    let batch = [a, b].map(|item_id| ScrapeQueueItem {
        item_id,
        library_id: library,
        item_type: "Movie".into(),
        name: "Queue".into(),
        observed_version_path: None,
        ..Default::default()
    });
    scrape_tracking::enqueue_scan_scrapes(&pool, &batch[..1]).await?;
    let mut barrier = pool.begin().await?;
    let pid = sqlx::query_scalar(
        "SELECT pg_backend_pid() FROM media_presentations WHERE entity_id=$1 FOR UPDATE",
    )
    .bind(entity)
    .fetch_one(&mut *barrier)
    .await?;
    let (deleted, queued) = tokio::join!(items::delete(&pool, a), async {
        let (writer, query) = wait_for_blocked_query(&mut barrier, pid).await?;
        assert!(query.contains("media_presentations"), "{query}");
        let (enqueue, release) = tokio::join!(
            scrape_tracking::enqueue_scan_scrapes(&pool, &batch),
            async {
                let (_, query) = wait_for_blocked_query(&mut barrier, writer).await?;
                assert!(
                    query.contains("media_entities") && query.contains("FOR SHARE"),
                    "{query}"
                );
                // A is still available for the delete cascade. The enqueue must
                // not have taken its conflict lock before waiting for sibling B.
                sqlx::query(
                    "SELECT version_id FROM metadata_scrape_queue WHERE version_id=$1 FOR UPDATE NOWAIT",
                )
                .bind(a)
                .fetch_one(&mut *barrier)
                .await?;
                barrier.commit().await?;
                anyhow::Ok(())
            }
        );
        release?;
        anyhow::Ok(enqueue?.0)
    });
    assert_eq!(deleted?.version_ids, [a]);
    assert_eq!(queued?, 1);
    let pending: Vec<i64> =
        sqlx::query_scalar("SELECT q.version_id FROM metadata_scrape_queue q JOIN media_versions v ON v.id=q.version_id WHERE v.library_id=$1")
            .bind(library)
            .fetch_all(&pool)
            .await?;
    assert_eq!(pending, [b]);
    libraries::delete(&pool, library).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn stale_enqueue_retains_renamed_companions_and_discards_unmatched_paths()
-> anyhow::Result<()> {
    use emby_db::{
        models::ScrapeQueueItem,
        repo::{items, libraries, scrape_tracking},
    };

    let pool = test_pool().await;
    let library =
        crate::common::insert_test_library(&pool, &format!("queue-{}", Uuid::new_v4()), "movies")
            .await;
    sqlx::query("UPDATE libraries SET paths = $2 WHERE id = $1")
        .bind(library)
        .bind(json!(["/before", "/after"]))
        .execute(&pool)
        .await?;
    let mut snapshot = Vec::new();
    for stem in ["existing", "fresh"] {
        let mut movie = empty_media_insert(stem.into(), "Movie", library);
        movie.path = Some(format!("/before/{stem}.mkv"));
        let item_id = items::insert(&pool, &movie).await?;
        snapshot.push(ScrapeQueueItem {
            item_id,
            library_id: library,
            item_type: movie.item_type,
            name: movie.name,
            // Physical callers without a separate snapshot still use media_path.
            observed_version_path: None,
            media_path: movie.path,
            nfo_path: Some(format!("/before/{stem}.nfo")),
            image_paths: vec![format!("/before/{stem}.jpg")],
            ..Default::default()
        });
    }
    scrape_tracking::enqueue_scan_scrapes(&pool, &snapshot[..1]).await?;
    let renamed =
        items::migrate_renamed_directory_paths_in_roots(&pool, library, "/before", "/after")
            .await?;
    assert_eq!(renamed.affected_ids.len(), 2);
    snapshot.reverse();
    snapshot.push(ScrapeQueueItem {
        name: "duplicate".into(),
        ..snapshot[0].clone()
    });
    assert_eq!(
        scrape_tracking::enqueue_scan_scrapes(&pool, &snapshot)
            .await?
            .0,
        2
    );
    let rows: Vec<(String, String, Option<String>, Value)> = sqlx::query_as(
        "SELECT q.name, q.media_path, q.nfo_path, q.image_paths FROM metadata_scrape_queue q
         JOIN media_versions v ON v.id=q.version_id WHERE v.library_id=$1 ORDER BY q.version_id",
    )
    .bind(library)
    .fetch_all(&pool)
    .await?;
    assert_eq!(
        rows,
        [
            (
                "existing".into(),
                "/after/existing.mkv".into(),
                Some("/after/existing.nfo".into()),
                json!(["/after/existing.jpg"])
            ),
            ("fresh".into(), "/after/fresh.mkv".into(), None, json!([])),
        ]
    );
    libraries::delete(&pool, library).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn independent_scan_matches_transactional_insert_and_rolls_back_as_one() -> anyhow::Result<()>
{
    use crate::common::insert_test_library;
    use emby_db::error::DbError;
    use emby_db::repo::{items, libraries};

    let pool = test_pool().await;
    let suffix = Uuid::new_v4();
    let library = insert_test_library(&pool, &format!("scan-{suffix}"), "movies").await;
    let mut row = empty_media_insert("Scanner".into(), "Movie", library);
    row.path = Some(format!("/{suffix}/independent.mkv"));
    row.source_group = Some("  ".into());
    let (first, entity, created) = items::insert_with_status(&pool, &row).await?;
    assert!(created);
    let state: (i64, i64, String, i64) = sqlx::query_as(
        "SELECT e.content_id, e.primary_version_id, c.type,
                (SELECT count(*) FROM content_keys k WHERE k.content_id=c.id)
           FROM media_entities e JOIN content_identities c ON c.id=e.content_id WHERE e.id=$1",
    )
    .bind(entity)
    .fetch_one(&pool)
    .await?;
    assert_eq!(
        state,
        (
            crate::common::content_for_version(&pool, first).await,
            first,
            "Movie".into(),
            0
        )
    );
    let duplicate = items::insert(&pool, &row).await.unwrap_err();
    assert_eq!(duplicate.sqlstate_code().as_deref(), Some("23505"));
    let counts: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM media_entities WHERE library_id=$1),
                (SELECT count(*) FROM media_presentations WHERE library_id=$1)",
    )
    .bind(library)
    .fetch_one(&pool)
    .await?;
    assert_eq!(counts, (1, 1));

    // Compare every persisted field except the generated IDs and the two
    // deliberate differences needed to force the grouped write path.
    row.path = Some(format!("/{suffix}/single.strm"));
    row.provider_ids = json!({"Tmdb": suffix.to_string()});
    row.original_title = Some("Original".into());
    row.production_year = Some(2025);
    row.community_rating = Some(8.25);
    row.date_modified = Some(Utc::now());
    row.overview = Some("Overview".into());
    row.tagline = Some("Tagline".into());
    row.extra_data = json!({"LockData": true, "TmdbCollectionId": "17",
                            "StrmTarget": "https://example.org/video", "ParsedName": "Local"});
    row.media_streams = json!([{"Type": "Subtitle", "Index": 4}]);
    row.media_sources = json!([{"Id": "source", "RunTimeTicks": 123}]);
    row.video_codec = Some("h264".into());
    row.audio_codec = Some("aac".into());
    row.width = Some(1920);
    row.height = Some(1080);
    row.average_frame_rate = Some(24.0);
    row.size = Some(456);
    let independent = items::insert(&pool, &row).await?;
    row.source_group = Some("package".into());
    row.path = Some(format!("/{suffix}/grouped.strm"));
    let grouped = items::insert(&pool, &row).await?;
    let snapshot = async |id: i64| {
        sqlx::query_scalar::<_, Value>(
            "SELECT jsonb_build_array(
                 to_jsonb(e) - 'id' - 'primary_version_id',
                 to_jsonb(p) - 'id' - 'entity_id' - 'source_group',
                 to_jsonb(v) - 'id' - 'entity_id' - 'presentation_id' - 'path')
             FROM media_versions v JOIN media_entities e ON e.id=v.entity_id
             JOIN media_presentations p ON p.id=v.presentation_id WHERE v.id=$1",
        )
        .bind(id)
        .fetch_one(&pool)
        .await
    };
    assert_eq!(snapshot(independent).await?, snapshot(grouped).await?);
    libraries::delete(&pool, library).await?;
    row.source_group = None;
    assert!(matches!(
        items::insert(&pool, &row).await,
        Err(DbError::NotFound(message)) if message == format!("Library {library} not found")
    ));
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn overlapping_rename_updates_versions_presentations_and_queue_across_batches()
-> anyhow::Result<()> {
    use crate::common::insert_test_library;
    use emby_db::repo::{items, libraries};

    let pool = test_pool().await;
    let library = insert_test_library(&pool, &format!("rename-{}", Uuid::new_v4()), "movies").await;
    sqlx::query("UPDATE libraries SET paths = $2 WHERE id = $1")
        .bind(library)
        .bind(json!(["/root"]))
        .execute(&pool)
        .await?;
    // Put the first row's destination in the last batch. All old paths must
    // be staged before any batch can claim a destination.
    sqlx::query(
        "WITH contents AS (
             INSERT INTO content_identities (type) SELECT 'Movie' FROM generate_series(1,257) RETURNING id
         ), numbered AS (
             SELECT id, row_number() OVER (ORDER BY id) n FROM contents
         ), entities AS (
             INSERT INTO media_entities (library_id, type, name, content_id)
             SELECT $1, 'Movie', CASE WHEN n=257 THEN 'child/1' ELSE n::text END, id
               FROM numbered ORDER BY n RETURNING id, name
         ), presentations AS (
             INSERT INTO media_presentations (library_id, entity_id, source_group)
             SELECT $1, id, '/root/' || name FROM entities RETURNING id, entity_id, source_group
         ), versions AS (
             INSERT INTO media_versions (library_id, entity_id, presentation_id, path,
                                         media_sources, media_streams)
             SELECT $1, entity_id, id, source_group || '/a.mkv',
                    jsonb_build_array(jsonb_build_object('Path', source_group || '/a.mkv')),
                    jsonb_build_array(jsonb_build_object('Type','Subtitle','Path',source_group || '/a.srt'))
               FROM presentations ORDER BY entity_id RETURNING id, path
         )
         INSERT INTO metadata_scrape_queue (version_id, name, observed_type, media_path, nfo_path, image_paths)
         SELECT id, 'Movie', 'Movie', path, replace(path, '.mkv', '.nfo'),
                jsonb_build_array(replace(path, '.mkv', '.jpg')) FROM versions",
    )
    .bind(library)
    .execute(&pool)
    .await?;
    let outcome =
        items::migrate_renamed_directory_paths_in_roots(&pool, library, "/root", "/root/child")
            .await?;
    assert!(!outcome.conflicted);
    assert_eq!(outcome.migrated_count, 257);
    let correct: Vec<i64> = sqlx::query_scalar(
        "SELECT v.id FROM media_versions v
          JOIN media_entities e ON e.id=v.entity_id
          JOIN media_presentations p ON p.id=v.presentation_id
          JOIN metadata_scrape_queue q ON q.version_id=v.id
         WHERE v.library_id=$1 AND p.source_group='/root/child/' || e.name
           AND v.path=p.source_group || '/a.mkv'
           AND v.media_sources->0->>'Path'=v.path
           AND v.media_streams->0->>'Path'=p.source_group || '/a.srt'
           AND q.media_path=v.path AND q.nfo_path=p.source_group || '/a.nfo'
           AND q.image_paths->>0=p.source_group || '/a.jpg' ORDER BY v.id",
    )
    .bind(library)
    .fetch_all(&pool)
    .await?;
    assert_eq!(correct, outcome.affected_ids);
    libraries::delete(&pool, library).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn probes_and_batch_deletion_pin_libraries_before_versions() -> anyhow::Result<()> {
    use crate::common::{insert_test_library, test_pool_with_size, wait_for_blocked_query};
    use emby_db::repo::{items, libraries};

    let pool = test_pool_with_size(2).await;
    let suffix = Uuid::new_v4();
    let first = insert_test_library(&pool, &format!("pin-a-{suffix}"), "movies").await;
    let second = insert_test_library(&pool, &format!("pin-b-{suffix}"), "movies").await;
    let mut row = empty_media_insert("Movie".into(), "Movie", first);
    row.path = Some(format!("/{suffix}/a.mkv"));
    let a = items::insert(&pool, &row).await?;
    row.library_id = second;
    row.path = Some(format!("/{suffix}/b.mkv"));
    let b = items::insert(&pool, &row).await?;

    // Both probe outcomes lock the item before the file,
    // then delete in reverse library order with a repeated ID.
    for (delete, runtime) in [(false, Some(123)), (false, None), (true, None)] {
        let observed_a = items::get_by_id(&pool, a)
            .await?
            .ok_or_else(|| anyhow::anyhow!("a"))?;
        let mut barrier = pool.begin().await?;
        let pid = sqlx::query_scalar(
            "SELECT pg_backend_pid() FROM media_versions WHERE id=$1 FOR UPDATE",
        )
        .bind(a)
        .fetch_one(&mut *barrier)
        .await?;
        let (write, release) =
            tokio::join!(
                async {
                    if delete {
                        let removed = items::delete_many(&pool, &[b, a, b]).await?;
                        assert_eq!(removed.version_ids.len(), 2);
                    } else {
                        items::persist_probed_media(
                            &pool,
                            &observed_a,
                            &emby_core::media_info::ProbedMediaFields {
                                media_sources: json!([]),
                                media_streams: json!([]),
                                video_codec: None,
                                audio_codec: None,
                                width: None,
                                height: None,
                                frame_rate: None,
                                container: None,
                                size: None,
                                bitrate: None,
                                run_time_ticks: runtime,
                                has_av_stream: runtime.is_some(),
                            },
                        )
                        .await?;
                    }
                    anyhow::Ok(())
                },
                async {
                    let (_, query) = wait_for_blocked_query(&mut barrier, pid).await?;
                    assert!(query.contains("media_versions"), "{query}");
                    let unlocked_owner = sqlx::query_scalar::<_, i64>(
                    "SELECT e.id FROM media_entities e JOIN media_versions v ON v.entity_id=e.id
                     WHERE v.id=$1 FOR NO KEY UPDATE OF e SKIP LOCKED",
                ).bind(a).fetch_optional(&mut *barrier).await?;
                    assert_eq!(
                        unlocked_owner, None,
                        "item must precede file, runtime={runtime:?}"
                    );
                    let expected = if delete {
                        vec![first, second]
                    } else {
                        vec![first]
                    };
                    let unlocked: Vec<i64> = sqlx::query_scalar(
                        "SELECT id FROM libraries WHERE id=ANY($1) FOR UPDATE SKIP LOCKED",
                    )
                    .bind(expected)
                    .fetch_all(&mut *barrier)
                    .await?;
                    assert!(unlocked.is_empty(), "unpinned libraries {unlocked:?}");
                    barrier.commit().await?;
                    anyhow::Ok(())
                }
            );
        release?;
        write?;
    }
    libraries::delete(&pool, first).await?;
    libraries::delete(&pool, second).await?;
    Ok(())
}
