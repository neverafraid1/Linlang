//! Integration tests for ItemsService endpoints.
//! Derived from openapi.json definitions.

use crate::common::{TestApp, test_pool};

/// GET /Items — requires auth → 401 without token
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_get_items_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app.get("/Items").send().await.unwrap();
    assert_eq!(resp.status(), 401);
}

/// GET /Items/Counts — requires auth → 401 without token
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_get_item_counts_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app.get("/Items/Counts").send().await.unwrap();
    assert_eq!(resp.status(), 401);
}

/// DELETE /Items — requires auth → 401 without token
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_delete_items_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app.delete("/Items?Ids=some-id").send().await.unwrap();
    assert_eq!(resp.status(), 401);
    check_deletion_revalidates_before_unlink(&app).await;
}

async fn check_deletion_revalidates_before_unlink(app: &TestApp) {
    use crate::common::{empty_media_insert, wait_for_blocked_query};
    use emby_db::repo::{items, libraries, users};
    use serde_json::json;
    let pool = test_pool().await;
    let root = tempfile::tempdir().unwrap();
    let old = root.path().join("old.mkv");
    let new = root.path().join("new.mkv");
    tokio::fs::write(&old, b"old").await.unwrap();
    tokio::fs::write(&new, b"new").await.unwrap();
    let name = format!("delete-{}", uuid::Uuid::new_v4());
    let library = libraries::insert(&pool, &name, "movies", &json!([root.path()]), &json!({}))
        .await
        .unwrap();
    let policy = json!({"IsAdministrator":true,"IsDisabled":false,"EnableAllDevices":true,"EnableAllFolders":true,"EnableContentDeletion":true});
    let uid = users::insert(&pool, &name, "", &policy, &json!({}))
        .await
        .unwrap();
    let token = app.authenticate_token(&name, &name).await;
    let mut movie = empty_media_insert(name, "Movie", library);
    movie.path = Some(old.to_string_lossy().into_owned());
    let id = items::insert(&pool, &movie).await.unwrap();
    let preview: serde_json::Value = app
        .get_auth(&format!("/Items/{id}/DeleteInfo"), &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(preview["Paths"], json!([old]));
    let mut writer = pool.begin().await.unwrap();
    let pid: i32 = sqlx::query_scalar(
        "UPDATE media_versions SET path=$2 WHERE id=$1 RETURNING pg_backend_pid()",
    )
    .bind(id)
    .bind(new.to_str().unwrap())
    .fetch_one(&mut *writer)
    .await
    .unwrap();
    let (result, ()) = tokio::join!(
        app.delete_auth(&format!("/Items/{id}"), &token).send(),
        async {
            wait_for_blocked_query(&mut writer, pid).await.unwrap();
            assert!(old.exists() && new.exists());
            writer.commit().await.unwrap();
        }
    );
    assert_eq!(result.unwrap().status(), 409);
    assert!(old.exists() && new.exists());
    assert_eq!(
        app.post_auth(&format!("/Items/{id}/DeleteVersion"), &token)
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    assert!(old.exists() && !new.exists());
    assert!(items::get_by_id(&pool, id).await.unwrap().is_none());

    // Two releases in the same directory, one with three versions.
    // Removing the current primary must not touch the second release.
    movie.name = "Film".to_owned();
    movie.source_group = Some(root.path().to_string_lossy().into_owned());
    let mut versions = Vec::new();
    for filename in ["Film 1080p.mkv", "Film 2160p.mkv", "Film 720p.mkv"] {
        let path = root.path().join(filename);
        tokio::fs::write(&path, b"version").await.unwrap();
        movie.path = Some(path.to_string_lossy().into_owned());
        versions.push((items::insert(&pool, &movie).await.unwrap(), path));
    }
    movie.name = "Different film".to_owned();
    movie.path = Some(old.to_string_lossy().into_owned());
    let other = items::insert(&pool, &movie).await.unwrap();
    let (first, first_path) = versions.remove(0);
    let entity = items::get_by_id(&pool, first)
        .await
        .unwrap()
        .unwrap()
        .entity_id;
    assert_eq!(
        items::version_paths_for_entity(&pool, library, entity)
            .await
            .unwrap()
            .len(),
        3
    );
    let response = app
        .post_auth(&format!("/Items/{first}/DeleteVersion"), &token)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 204);
    assert!(!first_path.exists());
    assert!(versions.iter().all(|(_, p)| p.exists()));
    assert_eq!(
        items::version_paths_for_entity(&pool, library, entity)
            .await
            .unwrap()
            .len(),
        2
    );
    let response = app
        .post_auth(
            &format!("/Items/{}/DeleteVersion?DeleteParent=true", versions[1].0),
            &token,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 204);
    for (id, path) in versions {
        assert!(!path.exists());
        assert!(items::get_by_id(&pool, id).await.unwrap().is_none());
    }
    assert!(old.exists());
    assert!(items::get_by_id(&pool, other).await.unwrap().is_some());
    libraries::delete(&pool, library).await.unwrap();
    users::delete(&pool, uid).await.unwrap();
}

/// GET /Items/{Id} with invalid UUID and no auth → 401 (auth checked first)
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_get_item_by_id_no_auth() {
    let app = TestApp::spawn().await;
    let resp = app.get("/Items/not-a-valid-uuid").send().await.unwrap();
    assert_eq!(
        resp.status(),
        401,
        "Auth should be checked before UUID validation"
    );
}

/// GET /Items/{Id} with invalid UUID and bad token → 401
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_get_item_by_id_invalid_token() {
    let app = TestApp::spawn().await;
    let resp = app
        .get_auth("/Items/not-a-valid-uuid", "fake-token-xyz")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401, "Invalid token should return 401");
}

/// GET /Items/{Id} with valid UUID format and bad token → 401
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_get_item_by_valid_uuid_invalid_token() {
    let app = TestApp::spawn().await;
    let fake_id = uuid::Uuid::new_v4();
    let resp = app
        .get_auth(&format!("/Items/{fake_id}"), "fake-token-xyz")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

/// GET /Library/MediaFolders — requires auth → 401 without token
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_library_media_folders_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app.get("/Library/MediaFolders").send().await.unwrap();
    assert_eq!(resp.status(), 401);
}

/// POST /Library/Refresh — requires admin auth → 401 without token
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_library_refresh_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app.post("/Library/Refresh").send().await.unwrap();
    assert_eq!(resp.status(), 401);
}

/// GET /Shows/NextUp — requires auth → 401 without token
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_shows_next_up_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app.get("/Shows/NextUp").send().await.unwrap();
    assert_eq!(resp.status(), 401);
}

/// GET /Shows/{Id}/Seasons — requires auth → 401 without token
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_shows_seasons_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app
        .get(&format!("/Shows/{}/Seasons", uuid::Uuid::new_v4()))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

/// GET /Shows/{Id}/Episodes — requires auth → 401 without token
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_shows_episodes_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app
        .get(&format!("/Shows/{}/Episodes", uuid::Uuid::new_v4()))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

/// GET /Genres — requires auth → 401 without token
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_genres_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app.get("/Genres").send().await.unwrap();
    assert_eq!(resp.status(), 401);
}

/// GET /Studios — requires auth → 401 without token
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_studios_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app.get("/Studios").send().await.unwrap();
    assert_eq!(resp.status(), 401);
}

/// GET /Persons — requires auth → 401 without token
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_persons_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app.get("/Persons").send().await.unwrap();
    assert_eq!(resp.status(), 401);
}

/// GET /Collections — requires auth → 401 without token
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_collections_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app.get("/Collections").send().await.unwrap();
    // Collections POST requires auth; GET may not exist — either 401 or 404 is fine
    // but it should NOT be a 500
    assert_ne!(resp.status(), 500, "Should not return 500");
}

/// POST /Collections — requires auth → 401 without token
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_create_collection_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app
        .post("/Collections")
        .json(&serde_json::json!({ "Name": "Test Collection" }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

/// GET /Playlists — requires auth → 401 without token
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_playlists_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app.get("/Playlists").send().await.unwrap();
    assert_ne!(resp.status(), 500, "Should not return 500");
}

/// POST /Playlists — requires auth → 401 without token
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_create_playlist_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app
        .post("/Playlists")
        .json(&serde_json::json!({ "Name": "Test Playlist" }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

/// GET /Sessions — requires auth → 401 without token
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_sessions_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app.get("/Sessions").send().await.unwrap();
    assert_eq!(resp.status(), 401);
}

/// GET /Devices — requires admin auth → 401 without token
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_devices_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app.get("/Devices").send().await.unwrap();
    assert_eq!(resp.status(), 401);
}

/// GET /Users/{id}/Views — requires auth → 401 without token
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_user_views_requires_auth() {
    let app = TestApp::spawn().await;
    let fake_id = uuid::Uuid::new_v4();
    let resp = app
        .get(&format!("/Users/{fake_id}/Views"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

/// GET /Users/{id}/Items — requires auth → 401 without token
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_user_items_requires_auth() {
    let app = TestApp::spawn().await;
    let fake_id = uuid::Uuid::new_v4();
    let resp = app
        .get(&format!("/Users/{fake_id}/Items"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

/// Module 10 contract suite: unscoped `/Items?Recursive=true`, mixed sort,
/// directory download guard, scoped `/Persons?IsFavorite`, case-insensitive item
/// types, multi-version & virtual `ExcludeItemIds`, container/genre/studio
/// filtering, Chinese search parity, partial library count safety, secondary
/// episode `StartItemId`/`AdjacentTo`, separator-tolerant `AdditionalParts`,
/// and BoxSet filter/admin favorite parity.
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_module10_items_browse_taxonomy_and_chinese_search_contracts() {
    use chrono::Utc;
    use serde_json::{Value, json};
    use uuid::Uuid;

    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let now = Utc::now();

    let admin_name = format!("m10-items-adm-{suffix}");
    let admin_id = emby_db::repo::users::insert(
        &pool,
        &admin_name,
        "",
        &json!({
            "IsAdministrator": true,
            "EnableAllFolders": true
        }),
        &json!({}),
    )
    .await
    .unwrap();
    let token = app
        .authenticate_token(&admin_name, &format!("dev-m10-{suffix}"))
        .await;

    let temp_dir = std::env::temp_dir().join(format!("linlang-m10-{suffix}"));
    let series_dir = temp_dir.join("ShowDir");
    tokio::fs::create_dir_all(&series_dir).await.unwrap();

    let lib_a = emby_db::repo::libraries::insert(
        &pool,
        &format!("M10 Lib A {suffix}"),
        "movies",
        &json!([temp_dir.to_string_lossy().to_string()]),
        &json!({}),
    )
    .await
    .unwrap();
    let lib_b = emby_db::repo::libraries::insert(
        &pool,
        &format!("M10 Lib B {suffix}"),
        "movies",
        &json!([format!("/tmp/m10-lib-b-{suffix}")]),
        &json!({}),
    )
    .await
    .unwrap();
    let tv_lib = emby_db::repo::libraries::insert(
        &pool,
        &format!("M10 TV Lib {suffix}"),
        "tvshows",
        &json!([series_dir.to_string_lossy().to_string()]),
        &json!({}),
    )
    .await
    .unwrap();

    // Multi-version movie in lib_a: Container=matroska, object-form Genres, mixed-case Studios
    let actor_a_key = format!("tmdb-m10-a-{suffix}");
    let actor_b_key = format!("tmdb-m10-b-{suffix}");
    let actor_a_name = format!("ActorA {suffix}");
    let actor_b_name = format!("ActorB {suffix}");

    let mv_v1 = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            name: "三体：黑暗森林".into(),
            sort_name: Some("santi heian senlin".into()),
            item_type: "Movie".into(),
            library_id: lib_a,
            date_created: now,
            community_rating: Some(9.2),
            container: Some("matroska".into()),
            genres: json!([{"Name": "Sci-Fi"}, "龙珠改"]),
            studios: json!([{"Name": "A24"}]),
            people: json!([{"Id": actor_a_key, "Name": actor_a_name, "Type": "Actor"}]),
            provider_ids: json!({"Tmdb": format!("9101{suffix}")}),
            path: Some(format!("{}/ThreeBody.1080p.mkv", temp_dir.display())),
            media_sources: json!([]),
            media_streams: json!([]),
            tags: json!([]),
            chapters: json!([]),
            external_urls: json!([]),
            remote_trailers: json!([]),
            locked_fields: json!([]),
            extra_data: json!({}),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mv_v2 = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            name: "三体：黑暗森林".into(),
            sort_name: Some("santi heian senlin".into()),
            item_type: "Movie".into(),
            library_id: lib_a,
            date_created: now,
            community_rating: Some(9.2),
            container: Some("matroska".into()),
            provider_ids: json!({"Tmdb": format!("9101{suffix}")}),
            path: Some(format!("{}/ThreeBody.4K.mkv", temp_dir.display())),
            media_sources: json!([]),
            media_streams: json!([]),
            people: json!([]),
            genres: json!([]),
            studios: json!([]),
            tags: json!([]),
            chapters: json!([]),
            external_urls: json!([]),
            remote_trailers: json!([]),
            locked_fields: json!([]),
            extra_data: json!({}),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    // Merge mv_v1 and mv_v2 into one multi-version Movie entity
    emby_db::repo::items::merge_versions_into_primary(&pool, mv_v1, &[mv_v2])
        .await
        .unwrap();
    let v1_row = emby_db::repo::items::get_by_id(&pool, mv_v1)
        .await
        .unwrap()
        .unwrap();
    let v2_row = emby_db::repo::items::get_by_id(&pool, mv_v2)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(v1_row.entity_id, v2_row.entity_id);

    // Movie in lib_b: Container="mov,mp4,m4a,3gp,3g2,mj2", lower rating 5.5
    let mv_b = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            name: format!("Low Rated MP4 {suffix}"),
            sort_name: Some(format!("aaa low rated {suffix}")),
            item_type: "Movie".into(),
            library_id: lib_b,
            date_created: now,
            community_rating: Some(5.5),
            container: Some("mov,mp4,m4a,3gp,3g2,mj2".into()),
            people: json!([{"Id": actor_b_key, "Name": actor_b_name, "Type": "Actor"}]),
            path: Some(format!("/tmp/m10-lib-b-{suffix}/low.mp4")),
            media_sources: json!([]),
            media_streams: json!([]),
            provider_ids: json!({}),
            genres: json!([]),
            studios: json!([]),
            tags: json!([]),
            chapters: json!([]),
            external_urls: json!([]),
            remote_trailers: json!([]),
            locked_fields: json!([]),
            extra_data: json!({}),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    // AdditionalParts with different separators (`Epic.Film.Part1.mkv` vs `Epic_Film_Part2.mkv`)
    let part1_id = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            name: "Epic Film".into(),
            sort_name: Some("epic film".into()),
            item_type: "Movie".into(),
            library_id: lib_a,
            date_created: now,
            path: Some(format!("{}/Epic.Film.Part1.mkv", temp_dir.display())),
            media_sources: json!([]),
            media_streams: json!([]),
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
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let part2_id = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            name: "Epic Film".into(),
            sort_name: Some("epic film".into()),
            item_type: "Movie".into(),
            library_id: lib_a,
            date_created: now,
            path: Some(format!("{}/Epic_Film_Part2.mkv", temp_dir.display())),
            media_sources: json!([]),
            media_streams: json!([]),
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
            ..Default::default()
        },
    )
    .await
    .unwrap();

    // Input order deliberately differs from both SortName and primary key.
    // Repeated and missing IDs must not claim a page position.
    for route in ["/Items".to_owned(), format!("/Users/{admin_id}/Items")] {
        let url = format!(
            "{route}?Recursive=true&IncludeItemTypes=Movie&Ids={part2_id},{mv_v1},{part2_id},{},{part1_id}",
            i64::MAX
        );
        let all = item_response(app.get_auth(&url, &token)).await;
        assert_eq!(all["TotalRecordCount"], 3, "{all}");
        for (offset, id) in [part2_id, mv_v1, part1_id].into_iter().enumerate() {
            let page =
                item_response(app.get_auth(&format!("{url}&StartIndex={offset}&Limit=1"), &token))
                    .await;
            assert_eq!(page["TotalRecordCount"], 3);
            assert_eq!(page["Items"][0]["Id"], id.to_string());
            assert_eq!(page["Items"][0]["Id"], all["Items"][offset]["Id"]);
        }
        let past_end =
            item_response(app.get_auth(&format!("{url}&StartIndex=4&Limit=1"), &token)).await;
        // Emby reports zero on a positive page beyond the end. A count-only
        // request still reports the full result size at the same offset.
        assert_eq!(past_end["TotalRecordCount"], 0);
        assert_eq!(past_end["Items"], serde_json::json!([]));
        let count =
            item_response(app.get_auth(&format!("{url}&StartIndex=4&Limit=0"), &token)).await;
        assert_eq!(count["TotalRecordCount"], 3);
        assert_eq!(count["Items"], serde_json::json!([]));
    }
    // Series pointing to real directory on disk + Season + Episodes (ep2 has 2 versions)
    let series_id = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            name: "黑袍纠察队".into(),
            sort_name: Some("heipao".into()),
            item_type: "Series".into(),
            library_id: tv_lib,
            is_folder: true,
            date_created: now,
            path: Some(series_dir.to_string_lossy().to_string()),
            media_sources: json!([]),
            media_streams: json!([]),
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
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let season_id = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            name: "龙珠改第一季".into(),
            sort_name: Some("season 01".into()),
            item_type: "Season".into(),
            library_id: tv_lib,
            parent_id: Some(series_id),
            series_id: Some(series_id),
            index_number: Some(1),
            is_folder: true,
            is_synthetic: true,
            date_created: now,
            media_sources: json!([]),
            media_streams: json!([]),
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
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let ep1 = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            name: "第一集 龙珠改".into(),
            sort_name: Some("ep 01".into()),
            item_type: "Episode".into(),
            library_id: tv_lib,
            parent_id: Some(season_id),
            series_id: Some(series_id),
            season_id: Some(season_id),
            index_number: Some(1),
            parent_index_number: Some(1),
            date_created: now,
            path: Some(format!("{}/S01E01.mkv", series_dir.display())),
            media_sources: json!([]),
            media_streams: json!([]),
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
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let ep2_v1 = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            name: "Ep 2".into(),
            sort_name: Some("ep 02".into()),
            item_type: "Episode".into(),
            library_id: tv_lib,
            parent_id: Some(season_id),
            series_id: Some(series_id),
            season_id: Some(season_id),
            index_number: Some(2),
            parent_index_number: Some(1),
            date_created: now,
            provider_ids: json!({"Tmdb": format!("8202{suffix}")}),
            path: Some(format!("{}/S01E02.1080p.mkv", series_dir.display())),
            media_sources: json!([]),
            media_streams: json!([]),
            people: json!([]),
            genres: json!([]),
            studios: json!([]),
            tags: json!([]),
            chapters: json!([]),
            external_urls: json!([]),
            remote_trailers: json!([]),
            locked_fields: json!([]),
            extra_data: json!({}),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let ep2_v2 = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            name: "Ep 2".into(),
            sort_name: Some("ep 02".into()),
            item_type: "Episode".into(),
            library_id: tv_lib,
            parent_id: Some(season_id),
            series_id: Some(series_id),
            season_id: Some(season_id),
            index_number: Some(2),
            parent_index_number: Some(1),
            date_created: now,
            provider_ids: json!({"Tmdb": format!("8202{suffix}")}),
            path: Some(format!("{}/S01E02.4K.mkv", series_dir.display())),
            media_sources: json!([]),
            media_streams: json!([]),
            people: json!([]),
            genres: json!([]),
            studios: json!([]),
            tags: json!([]),
            chapters: json!([]),
            external_urls: json!([]),
            remote_trailers: json!([]),
            locked_fields: json!([]),
            extra_data: json!({}),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    emby_db::repo::items::merge_versions_into_primary(&pool, ep2_v1, &[ep2_v2])
        .await
        .unwrap();
    let ep2_v1_row = emby_db::repo::items::get_by_id(&pool, ep2_v1)
        .await
        .unwrap()
        .unwrap();
    let ep2_v2_row = emby_db::repo::items::get_by_id(&pool, ep2_v2)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ep2_v1_row.entity_id, ep2_v2_row.entity_id);
    let ep3 = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            name: "Ep 3".into(),
            sort_name: Some("ep 03".into()),
            item_type: "Episode".into(),
            library_id: tv_lib,
            parent_id: Some(season_id),
            series_id: Some(series_id),
            season_id: Some(season_id),
            index_number: Some(3),
            parent_index_number: Some(1),
            date_created: now,
            path: Some(format!("{}/S01E03.mkv", series_dir.display())),
            media_sources: json!([]),
            media_streams: json!([]),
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
            ..Default::default()
        },
    )
    .await
    .unwrap();

    // Materialize people and mark both ActorA (lib_a) & ActorB (lib_b) favorite
    emby_db::repo::people::upsert_stubs(
        &pool,
        &[
            emby_db::repo::people::PersonStub {
                identity_key: actor_a_key.clone(),
                name: actor_a_name.clone(),
                provider_ids: json!({}),
                image_url: None,
            },
            emby_db::repo::people::PersonStub {
                identity_key: actor_b_key.clone(),
                name: actor_b_name.clone(),
                provider_ids: json!({}),
                image_url: None,
            },
        ],
    )
    .await
    .unwrap();
    let person_a = emby_db::repo::people::get_by_identity(&pool, &actor_a_key)
        .await
        .unwrap()
        .unwrap();
    let person_b = emby_db::repo::people::get_by_identity(&pool, &actor_b_key)
        .await
        .unwrap()
        .unwrap();
    emby_db::repo::people::set_favorite(&pool, admin_id, person_a.id, true)
        .await
        .unwrap();
    emby_db::repo::people::set_favorite(&pool, admin_id, person_b.id, true)
        .await
        .unwrap();

    // BoxSets: Alpha (with mv_v1), Zulu (empty)
    let box_alpha =
        emby_db::repo::collections::insert_with_items(&pool, "Alpha Box", None, &[mv_v1], false)
            .await
            .unwrap();
    let box_empty =
        emby_db::repo::collections::insert_with_items(&pool, "Zulu Empty Box", None, &[], false)
            .await
            .unwrap();
    // The member is the movie, irrespective of which file the client sends.
    let box_detail = format!("/Users/{admin_id}/Items/{box_alpha}");
    let before = item_response(app.get_auth(&box_detail, &token)).await;
    assert_eq!(before["ChildCount"], 1);
    app.post_auth(
        &format!("/Collections/{box_alpha}/Items?Ids={mv_v2},{mv_v1}"),
        &token,
    )
    .send()
    .await
    .unwrap()
    .error_for_status()
    .unwrap();
    let after = item_response(app.get_auth(&box_detail, &token)).await;
    assert_eq!(after["ChildCount"], 1);
    assert_eq!(after["Etag"], before["Etag"]);
    let box_alpha_pub = box_alpha;
    let box_empty_pub = box_empty;

    // Playlist with Chinese name for Chinese search + ExcludeItemIds
    let pl_id = emby_db::repo::playlists::insert(&pool, "龙珠改收藏", admin_id, Some("Video"))
        .await
        .unwrap();
    let pl_pub = pl_id;

    // Bug #1: Unscoped GET /Items?Recursive=true without UserId must return 200 (not 500),
    // and EnableUserData=false must omit UserData on Person items.
    let unscoped = app
        .get("/Items?Recursive=true&EnableUserData=false&Limit=50")
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap();
    assert_eq!(
        unscoped.status(),
        200,
        "Unscoped GET /Items?Recursive=true without UserId must return 200"
    );
    let unscoped_body: Value = unscoped.json().await.unwrap();
    for item in unscoped_body["Items"].as_array().unwrap() {
        assert!(
            item.get("UserData").is_none(),
            "EnableUserData=false must omit UserData on all items including Person: {item}"
        );
    }

    // A hidden field remains usable as a sort key before mixed paging.
    // Both favorite people outrank movies despite the descending secondary name sort.
    for show_user_data in [true, false] {
        for (offset, expected) in [(0, &actor_b_name), (1, &actor_a_name)] {
            let mixed: Value = app.get(&format!(
                "/Items?Recursive=true&UserId={admin_id}&IncludeItemTypes=Movie,Person&SortBy=IsFavoriteOrLiked,SortName&SortOrder=Descending,Descending&StartIndex={offset}&Limit=1&EnableUserData={show_user_data}"
            )).header("X-Emby-Token", &token).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
            let first = &mixed["Items"][0];
            assert_eq!(first["Name"].as_str(), Some(expected.as_str()), "{mixed}");
            assert_eq!(first["Type"], "Person");
            assert!(first.get("UserData").is_none(), "{mixed}");
        }
    }

    // Bug #4: Mixed /Items with SortBy=CommunityRating&SortOrder=Descending (no Fields=)
    let mixed_sorted: Value = app
        .get("/Items?Recursive=true&SortBy=CommunityRating&SortOrder=Descending&Limit=50")
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mixed_names: Vec<&str> = mixed_sorted["Items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v["Name"].as_str())
        .collect();
    let pos_high = mixed_names
        .iter()
        .position(|n| *n == "三体：黑暗森林")
        .expect("high-rated movie missing");
    let pos_low = mixed_names
        .iter()
        .position(|n| *n == format!("Low Rated MP4 {suffix}"))
        .expect("low-rated movie missing");
    assert!(
        pos_high < pos_low,
        "Mixed /Items SortBy=CommunityRating Descending must place 9.2 before 5.5 even without Fields=CommunityRating: {mixed_names:?}"
    );

    // Bug #5: Downloading a Series folder must fail cleanly (not 200 streaming a directory inode)
    let series_dl = app
        .get(&format!("/Items/{series_id}/Download"))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap();
    assert_ne!(
        series_dl.status(),
        200,
        "GET /Items/{{series}}/Download must not return 200 for a folder"
    );
    let series_file = app
        .get(&format!("/Items/{series_id}/File"))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap();
    assert_ne!(
        series_file.status(),
        200,
        "GET /Items/{{series}}/File must not return 200 for a folder"
    );

    // Bug #6: GET /Persons?IsFavorite=true must honor ParentId and IncludeItemTypes
    let scoped_fav_persons: Value = app
        .get(&format!(
            "/Persons?UserId={admin_id}&IsFavorite=true&ParentId={lib_a}&IncludeItemTypes=Movie"
        ))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let scoped_fav_names: Vec<&str> = scoped_fav_persons["Items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v["Name"].as_str())
        .collect();
    assert!(scoped_fav_names.contains(&actor_a_name.as_str()));
    assert!(
        !scoped_fav_names.contains(&actor_b_name.as_str()),
        "GET /Persons?IsFavorite=true must honor ParentId scope: {scoped_fav_names:?}"
    );

    // Bug #7: Case-insensitive IncludeItemTypes & ExcludeItemTypes
    let lower_movies: Value = app
        .get(&format!(
            "/Users/{admin_id}/Items?Recursive=true&ParentId={lib_a}&IncludeItemTypes=movie"
        ))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        !lower_movies["Items"].as_array().unwrap().is_empty(),
        "IncludeItemTypes=movie (lowercase) must match Movie items"
    );
    let lower_suggestions: Value = app
        .get(&format!(
            "/Users/{admin_id}/Suggestions?IncludeItemTypes=movie"
        ))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        !lower_suggestions["Items"].as_array().unwrap().is_empty(),
        "/Suggestions?IncludeItemTypes=movie (lowercase) must match Movie items"
    );

    // Bug #8: ExcludeItemIds on secondary multi-version ID, BoxSet, Playlist, Person-only
    let mv_v2_pub = mv_v2;
    let excluded_mv: Value = app
        .get(&format!(
            "/Users/{admin_id}/Items?Recursive=true&ParentId={lib_a}&IncludeItemTypes=Movie&ExcludeItemIds={mv_v2_pub}"
        ))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let excluded_mv_names: Vec<&str> = excluded_mv["Items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v["Name"].as_str())
        .collect();
    assert!(
        !excluded_mv_names.contains(&"三体：黑暗森林"),
        "ExcludeItemIds with secondary multi-version ID must exclude the collapsed entity: {excluded_mv_names:?}"
    );

    let excluded_pl: Value = app
        .get(&format!(
            "/Users/{admin_id}/Items?Recursive=true&IncludeItemTypes=Playlist&ExcludeItemIds={pl_pub}"
        ))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        excluded_pl["Items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|v| v["Id"].as_str() != Some(&pl_pub.to_string())),
        "ExcludeItemIds must filter Playlist-only queries"
    );

    let excluded_person: Value = app
        .get(&format!(
            "/Users/{admin_id}/Items?Recursive=true&IncludeItemTypes=Person&ExcludeItemIds={}",
            person_a.id
        ))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        excluded_person["Items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|v| v["Name"].as_str() != Some(actor_a_name.as_str())),
        "ExcludeItemIds must filter Person-only queries"
    );

    // Bug #9: Containers (mkv -> matroska, mp4 -> mov,mp4,...), case-insensitive Genres (object-form) & Studios
    let mkv_items: Value = app
        .get(&format!(
            "/Users/{admin_id}/Items?Recursive=true&ParentId={lib_a}&Containers=mkv"
        ))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        mkv_items["Items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["Name"] == "三体：黑暗森林"),
        "Containers=mkv must match container='matroska'"
    );
    let mp4_items: Value = app
        .get(&format!(
            "/Users/{admin_id}/Items?Recursive=true&ParentId={lib_b}&Containers=mp4"
        ))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        mp4_items["Items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["Name"] == format!("Low Rated MP4 {suffix}")),
        "Containers=mp4 must match container='mov,mp4,m4a,3gp,3g2,mj2'"
    );
    let genre_items: Value = app
        .get(&format!(
            "/Users/{admin_id}/Items?Recursive=true&ParentId={lib_a}&Genres=sci-fi"
        ))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        genre_items["Items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["Name"] == "三体：黑暗森林"),
        "Genres=sci-fi must match case-insensitively and handle object-form genres"
    );
    let studio_items: Value = app
        .get(&format!(
            "/Users/{admin_id}/Items?Recursive=true&ParentId={lib_a}&Studios=a24"
        ))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        studio_items["Items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["Name"] == "三体：黑暗森林"),
        "Studios=a24 must match 'A24' case-insensitively"
    );

    // Bug #10: Chinese search with whitespace/punctuation (`三体 黑暗森林` -> `三体：黑暗森林`),
    // plus /Shows/{id}/Seasons, /Shows/{id}/Episodes, and Playlist Chinese search
    let zh_items: Value = app
        .get(&format!(
            "/Users/{admin_id}/Items?Recursive=true&ParentId={lib_a}"
        ))
        .query(&[("SearchTerm", "三体 黑暗森林")])
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        zh_items["Items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["Name"] == "三体：黑暗森林"),
        "Chinese search '三体 黑暗森林' must match '三体：黑暗森林'"
    );
    let zh_seasons: Value = app
        .get(&format!("/Shows/{series_id}/Seasons?SearchTerm=lzg"))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        zh_seasons["Items"].as_array().unwrap().len(),
        1,
        "/Shows/{{id}}/Seasons must enable Chinese pinyin search"
    );
    let zh_episodes: Value = app
        .get(&format!("/Shows/{series_id}/Episodes?SearchTerm=lzg"))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        zh_episodes["Items"].as_array().unwrap().len(),
        1,
        "/Shows/{{id}}/Episodes must enable Chinese pinyin search"
    );
    let zh_playlists: Value = app
        .get(&format!(
            "/Users/{admin_id}/Items?Recursive=true&IncludeItemTypes=Playlist&SearchTerm=lzg"
        ))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        zh_playlists["Items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["Name"] == "龙珠改收藏"),
        "Playlist browse must honor Chinese pinyin search"
    );

    // Names do not identify a playlist. Paging equal titles in either
    // direction must visit both IDs exactly once, including with pinyin on.
    let twin = emby_db::repo::playlists::insert(&pool, "龙珠改收藏", admin_id, Some("Video"))
        .await
        .unwrap();
    let same_name = format!(
        "/Users/{admin_id}/Items?Recursive=true&IncludeItemTypes=Playlist&Ids={twin},{pl_id}&SearchTerm=lzg&SortBy=SortName&Limit=1"
    );
    for (order, ids) in [("Ascending", [pl_id, twin]), ("Descending", [twin, pl_id])] {
        for (index, id) in ids.into_iter().enumerate() {
            let page = item_response(app.get_auth(
                &format!("{same_name}&SortOrder={order}&StartIndex={index}"),
                &token,
            ))
            .await;
            assert_eq!(page["TotalRecordCount"], 2);
            assert_eq!(page["Items"][0]["Id"], id.to_string());
        }
    }
    emby_db::repo::playlists::delete(&pool, twin).await.unwrap();

    // The same snapshot must include every visible library.
    let legacy: bool =
        sqlx::query_scalar("SELECT to_regclass('public.library_item_counts') IS NOT NULL")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(!legacy);
    let multi_lib_counts = emby_db::repo::items::count_by_type_for_user_in_libraries_with_policy(
        &pool,
        None,
        Some(&[lib_a, lib_b]),
        Some(admin_id),
        None,
        Default::default(),
    )
    .await
    .unwrap();
    let movie_count = multi_lib_counts
        .iter()
        .find(|(t, _)| t == "Movie")
        .map(|(_, c)| *c)
        .unwrap_or(0);
    // lib_a has 3 collapsed Movie entities (mv_v1/v2, part1, part2); lib_b has 1 (mv_b) => total 4
    assert_eq!(movie_count, 4, "Live counts must cover both libraries");

    // Bug #13: Secondary multi-version episode StartItemId & AdjacentTo + separator-tolerant AdditionalParts
    let ep2_v2_pub = ep2_v2;
    let eps_from_v2: Value = app
        .get(&format!(
            "/Shows/{series_id}/Episodes?StartItemId={ep2_v2_pub}"
        ))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ep_names: Vec<&str> = eps_from_v2["Items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v["Name"].as_str())
        .collect();
    assert_eq!(
        ep_names,
        vec!["Ep 2", "Ep 3"],
        "StartItemId with secondary episode version ID must slice starting at Ep 2"
    );
    assert_eq!(eps_from_v2["TotalRecordCount"], 2);

    let show = format!("/Shows/{series_id}/Episodes");
    for (options, total, expected) in [
        (format!("StartItemId={ep2_v2}&StartIndex=1"), 2, ep3),
        (format!("AdjacentTo={ep1}&StartIndex=2"), 3, ep1),
        (format!("AdjacentTo={series_id}&StartIndex=2"), 3, ep3),
        (format!("StartItemId={ep3}&AdjacentTo={ep2_v2}"), 1, ep3),
        (
            format!("StartItemId={ep2_v2}&SortBy=IndexNumber&SortOrder=Descending&StartIndex=1"),
            2,
            ep1,
        ),
        (
            format!("AdjacentTo={ep2_v2}&EnableTotalRecordCount=false"),
            0,
            ep1,
        ),
    ] {
        let url = format!("{show}?Limit=1&{options}");
        let page = item_response(app.get_auth(&url, &token)).await;
        assert_eq!(page["TotalRecordCount"], total, "{url} -> {page}");
        assert_eq!(page["Items"].as_array().unwrap().len(), 1);
        assert_eq!(
            page["Items"][0]["Id"],
            expected.to_string(),
            "{url} -> {page}"
        );
    }
    for options in ["StartIndex=2&Limit=1", "Limit=0"] {
        let url = format!("{show}?StartItemId={ep2_v2}&{options}");
        let page = item_response(app.get_auth(&url, &token)).await;
        assert_eq!(page["TotalRecordCount"], 2, "{url} -> {page}");
        assert_eq!(page["Items"], serde_json::json!([]));
    }

    let episodes = format!("/Shows/{series_id}/Episodes?Ids={ep3},{ep2_v2},{ep1},{ep3}");
    for (options, total, expected) in [
        ("StartIndex=1".to_owned(), 3, ep2_v2),
        (format!("StartIndex=1&ExcludeItemIds={ep2_v1}"), 2, ep1),
        (format!("StartItemId={ep2_v1}&StartIndex=1"), 2, ep1),
        (format!("AdjacentTo={ep2_v1}&StartIndex=1"), 3, ep3),
        (
            format!("StartItemId={ep2_v1}&ExcludeItemIds={ep2_v1}&StartIndex=1"),
            2,
            ep1,
        ),
    ] {
        let url = format!("{episodes}&Limit=1&{options}");
        let page = item_response(app.get_auth(&url, &token)).await;
        assert_eq!(page["TotalRecordCount"], total, "{url} -> {page}");
        assert_eq!(page["Items"].as_array().unwrap().len(), 1);
        assert_eq!(
            page["Items"][0]["Id"],
            expected.to_string(),
            "{url} -> {page}"
        );
    }
    let additional_parts: Value = app
        .get(&format!("/Videos/{part1_id}/AdditionalParts"))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        additional_parts["Items"].as_array().unwrap().len(),
        1,
        "AdditionalParts must match sibling part with different filename separators (Epic.Film.Part1 vs Epic_Film_Part2)"
    );

    // Bug #14: BoxSet filters (IsFolder=false, NameStartsWith, ExcludeItemIds) & admin favoriting empty BoxSet
    let box_non_folder: Value = app
        .get(&format!(
            "/Users/{admin_id}/Items?Recursive=true&IncludeItemTypes=BoxSet&IsFolder=false"
        ))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        box_non_folder["Items"].as_array().unwrap().len(),
        0,
        "BoxSet query with IsFolder=false must return empty"
    );
    let box_prefix: Value = app
        .get(&format!(
            "/Users/{admin_id}/Items?Recursive=true&IncludeItemTypes=BoxSet&NameStartsWith=A"
        ))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let box_prefix_names: Vec<&str> = box_prefix["Items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v["Name"].as_str())
        .collect();
    assert_eq!(
        box_prefix_names,
        vec!["Alpha Box"],
        "BoxSet browse must honor NameStartsWith"
    );
    let box_excluded: Value = app
        .get(&format!(
            "/Users/{admin_id}/Items?Recursive=true&IncludeItemTypes=BoxSet&ExcludeItemIds={box_alpha_pub}"
        ))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        box_excluded["Items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|v| v["Id"].as_str() != Some(&box_alpha_pub.to_string())),
        "BoxSet browse must honor ExcludeItemIds"
    );
    let fav_empty_box = app
        .post(&format!("/Users/{admin_id}/FavoriteItems/{box_empty_pub}"))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap();
    assert_eq!(
        fav_empty_box.status(),
        200,
        "Admin must be able to favorite an empty BoxSet without 404"
    );

    // Cleanup
    let _ = tokio::fs::remove_dir_all(&temp_dir).await;
    let _ = emby_db::repo::collections::delete(&pool, box_alpha).await;
    let _ = emby_db::repo::collections::delete(&pool, box_empty).await;
    let _ = emby_db::repo::playlists::delete(&pool, pl_id).await;
    for id in [
        ep1, ep2_v1, ep2_v2, ep3, season_id, series_id, mv_v1, mv_v2, mv_b, part1_id, part2_id,
    ] {
        let _ = emby_db::repo::items::delete(&pool, id).await;
    }
    let _ = emby_db::repo::libraries::delete(&pool, lib_a).await;
    let _ = emby_db::repo::libraries::delete(&pool, lib_b).await;
    let _ = emby_db::repo::libraries::delete(&pool, tv_lib).await;
    let _ = emby_db::repo::users::delete(&pool, admin_id).await;
}

/// Regression contract for single-track BIGINT media IDs & dedicated `user_images`:
/// 1. Non-numeric item ID (including raw UUID) returns Emby-compatible 500 `"Unrecognized Guid format."`,
///    while unknown numeric IDs return 404 on detail and empty array on `/Items?Ids=`.
/// 2. Polymorphic `/Users/{u}/Items/{id}` dispatches cleanly across Movie, Library, Collection,
///    Playlist, Person, and Genre using distinct numeric IDs (`>= 10`).
/// 3. User avatars live in `user_images`, expose `PrimaryImageTag`, serve 200, and clean up on user deletion.
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_single_bigint_wire_contracts_polymorphic_lookup_and_user_images() {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = uuid::Uuid::new_v4().simple().to_string();

    let (admin_id, token, _) = app
        .create_and_login_user(&pool, &format!("bigint-adm-{suffix}"), true)
        .await;
    let avatar_name = format!("bigint-avatar-{suffix}");
    let (avatar_user_id, _, _) = app.create_and_login_user(&pool, &avatar_name, false).await;

    let lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("BigInt Lib {suffix}"),
        "movies",
        &serde_json::json!([format!("/tmp/bigint-{suffix}")]),
        &serde_json::json!({}),
    )
    .await
    .unwrap();
    let genre_name = format!("BigIntGenre{suffix}");
    let actor_key = format!("tmdb-bigint-actor-{suffix}");
    let actor_name = format!("BigInt Actor {suffix}");
    let movie_id = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            name: format!("BigInt Movie {suffix}"),
            sort_name: Some(format!("bigint movie {suffix}")),
            item_type: "Movie".into(),
            library_id: lib_id,
            date_created: chrono::Utc::now(),
            path: Some(format!("/tmp/bigint-{suffix}/film.mkv")),
            genres: serde_json::json!([genre_name]),
            people: serde_json::json!([{ "Id": actor_key, "Name": actor_name, "Type": "Actor" }]),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let person_rows = emby_db::repo::people::upsert_stubs(
        &pool,
        &[emby_db::repo::people::PersonStub {
            identity_key: actor_key.clone(),
            name: actor_name.clone(),
            provider_ids: serde_json::json!({}),
            image_url: None,
        }],
    )
    .await
    .unwrap();
    let person_id = person_rows[0].id;
    let col_id = emby_db::repo::collections::insert_with_items(
        &pool,
        &format!("BigInt Col {suffix}"),
        None,
        &[movie_id],
        false,
    )
    .await
    .unwrap();
    let pl_id = emby_db::repo::playlists::insert(
        &pool,
        &format!("BigInt Pl {suffix}"),
        admin_id,
        Some("Video"),
    )
    .await
    .unwrap();
    let genre_id =
        emby_db::repo::taxonomy::ensure_genre_rows(&pool, std::slice::from_ref(&genre_name))
            .await
            .unwrap()[0]
            .id;

    emby_db::repo::images::upsert_owner_image(
        &pool,
        "Genre",
        genre_id,
        "Primary",
        0,
        &format!("/art/{genre_id}.jpg"),
        "genre-art",
        None,
        None,
        None,
        "jpeg",
    )
    .await
    .unwrap();
    for enabled in [true, false, true] {
        let page = item_response(app.get_auth(
            &format!("/Genres?UserId={admin_id}&SearchTerm={genre_name}&EnableImages={enabled}"),
            &token,
        ))
        .await;
        let genre = &page["Items"][0];
        assert_eq!(genre["Id"], genre_id.to_string());
        if enabled {
            assert_eq!(genre["ImageTags"]["Primary"], "genre-art");
        } else {
            assert!(genre.get("ImageTags").is_none());
            assert!(genre.get("BackdropImageTags").is_none());
        }
    }

    // All 6 media-domain resources share `emby_public_media_id_seq` (`>= 10`) and never collide.
    let all_ids = [lib_id, movie_id, person_id, col_id, pl_id, genre_id];
    assert!(all_ids.iter().all(|&id| id >= 10));
    let unique_ids: std::collections::HashSet<i64> = all_ids.iter().copied().collect();
    assert_eq!(unique_ids.len(), all_ids.len());

    // 1. Non-numeric ID (raw UUID) -> 500 "Unrecognized Guid format."; unknown numeric -> 404 / empty.
    let raw_uuid = uuid::Uuid::new_v4();
    let invalid_resp = app
        .get(&format!("/Users/{admin_id}/Items/{raw_uuid}"))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap();
    assert_eq!(invalid_resp.status(), 500);
    assert_eq!(
        invalid_resp.text().await.unwrap(),
        "Unrecognized Guid format."
    );

    let unknown_detail = app
        .get(&format!("/Users/{admin_id}/Items/999999999"))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap();
    assert_eq!(unknown_detail.status(), 404);

    let unknown_list: serde_json::Value = app
        .get("/Items?Ids=999999999")
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(unknown_list["Items"].as_array().unwrap().len(), 0);

    // 2. Polymorphic `/Users/{u}/Items/{id}` works for all 6 resource types.
    for (id, expected_type) in [
        (lib_id, "CollectionFolder"),
        (movie_id, "Movie"),
        (col_id, "BoxSet"),
        (pl_id, "Playlist"),
        (person_id, "Person"),
        (genre_id, "Genre"),
    ] {
        let resp = app
            .get(&format!("/Users/{admin_id}/Items/{id}"))
            .header("X-Emby-Token", &token)
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            200,
            "polymorphic detail lookup failed for {expected_type} ({id})"
        );
        let body: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(body["Type"], expected_type);
        assert_eq!(body["Id"], id.to_string());
    }

    // 3. Dedicated `user_images` lifecycle: store -> PrimaryImageTag -> serve 200 -> delete user cleanup.
    // Standard 1x1 RGBA PNG (67 bytes)
    const PNG_1X1: &[u8] = &[
        0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D, 0x49, 0x48, 0x44,
        0x52, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x06, 0x00, 0x00, 0x00, 0x1F,
        0x15, 0xC4, 0x89, 0x00, 0x00, 0x00, 0x0A, 0x49, 0x44, 0x41, 0x54, 0x78, 0x9C, 0x63, 0x00,
        0x01, 0x00, 0x00, 0x05, 0x00, 0x01, 0x0D, 0x0A, 0x2D, 0xB4, 0x00, 0x00, 0x00, 0x00, 0x49,
        0x45, 0x4E, 0x44, 0xAE, 0x42, 0x60, 0x82,
    ];
    let avatar_path = std::env::temp_dir().join(format!("linlang-avatar-{suffix}.png"));
    tokio::fs::write(&avatar_path, PNG_1X1).await.unwrap();
    emby_db::repo::images::upsert_user_image(
        &pool,
        avatar_user_id,
        "Primary",
        0,
        avatar_path.to_str().unwrap(),
        "avatar-tag-1",
        Some(1),
        Some(1),
        PNG_1X1.len() as i64,
        "png",
    )
    .await
    .unwrap();

    let avatar_count_in_user_images: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM user_images WHERE user_id = $1")
            .bind(avatar_user_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(avatar_count_in_user_images, 1);

    let user_dto: serde_json::Value = app
        .get(&format!("/Users/{avatar_user_id}"))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        user_dto["PrimaryImageTag"].as_str(),
        Some("avatar-tag-1"),
        "user DTO must expose PrimaryImageTag from user_images: {user_dto}"
    );

    let serve_avatar = app
        .get(&format!("/Users/{avatar_user_id}/Images/Primary"))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap();
    assert_eq!(serve_avatar.status(), 200);
    assert_eq!(serve_avatar.headers()["content-type"], "image/png");
    assert_eq!(serve_avatar.headers()["etag"], r#""avatar-tag-1""#);
    assert_eq!(
        serve_avatar.headers()["cache-control"],
        "private, max-age=0, must-revalidate"
    );
    assert_eq!(serve_avatar.bytes().await.unwrap().as_ref(), PNG_1X1);
    let check_missing = async |url: &str, name: &str, kind: &str| {
        let response = app.get_auth(url, &token).send().await.unwrap();
        assert_eq!(response.status(), 404);
        assert_eq!(
            response.text().await.unwrap(),
            format!("{name} does not have an image of type {kind}")
        );
    };
    for (kind, index) in [("Primary", 1), ("Thumb", 0)] {
        let url = format!("/Users/{avatar_user_id}/Images/{kind}/{index}");
        check_missing(&url, &avatar_name, kind).await;
    }
    let lower = format!("/Users/{avatar_user_id}/Images/primary/0");
    let head = || {
        app.client
            .head(format!("{}{lower}", app.base_url))
            .header("X-Emby-Token", &token)
            .send()
    };
    let present = head().await.unwrap();
    assert_eq!(present.status(), 200);
    assert_eq!(
        present.headers()["content-length"],
        PNG_1X1.len().to_string()
    );
    assert_eq!(present.headers()["etag"], r#""avatar-tag-1""#);
    let revalidate = || {
        app.get_auth(&format!("{lower}?Tag=avatar-tag-1"), &token)
            .header("If-None-Match", r#""avatar-tag-1""#)
            .send()
    };
    let unchanged = revalidate().await.unwrap();
    assert_eq!(unchanged.status(), 304);
    assert_eq!(unchanged.headers()["etag"], r#""avatar-tag-1""#);
    assert_eq!(
        unchanged.headers()["cache-control"],
        "private, max-age=31536000, immutable"
    );
    tokio::fs::remove_file(&avatar_path).await.unwrap();
    assert_eq!(head().await.unwrap().status(), 404);
    assert_eq!(revalidate().await.unwrap().status(), 404);
    check_missing(&lower, &avatar_name, "primary").await;
    tokio::fs::write(&avatar_path, PNG_1X1).await.unwrap();
    // Delete one slot, keep the external file, then exercise the user cascade.
    assert_eq!(
        app.delete(&lower)
            .header("X-Emby-Token", &token)
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    assert!(avatar_path.exists());
    assert_eq!(head().await.unwrap().status(), 404);
    emby_db::repo::images::upsert_user_image(
        &pool,
        avatar_user_id,
        "Primary",
        0,
        avatar_path.to_str().unwrap(),
        "avatar-tag-2",
        Some(1),
        Some(1),
        PNG_1X1.len() as i64,
        "png",
    )
    .await
    .unwrap();
    assert_eq!(head().await.unwrap().headers()["etag"], r#""avatar-tag-2""#);
    let changed = revalidate().await.unwrap();
    assert_eq!(changed.status(), 200);
    assert_eq!(changed.headers()["etag"], r#""avatar-tag-2""#);
    assert_eq!(
        changed.headers()["cache-control"],
        "private, max-age=0, must-revalidate"
    );

    let del_user = app
        .delete(&format!("/Users/{avatar_user_id}"))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap();
    assert_eq!(del_user.status(), 204);
    let deleted = avatar_user_id.simple().to_string();
    let url = format!("/Users/{deleted}/Images/Primary");
    check_missing(&url, &deleted, "Primary").await;
    let _ = tokio::fs::remove_file(&avatar_path).await;
    let remaining_user_images: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM user_images WHERE user_id = $1")
            .bind(avatar_user_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(remaining_user_images, 0);

    // Cleanup
    let _ = emby_db::repo::collections::delete(&pool, col_id).await;
    let _ = emby_db::repo::playlists::delete(&pool, pl_id).await;
    let _ = emby_db::repo::items::delete(&pool, movie_id).await;
    let _ = emby_db::repo::libraries::delete(&pool, lib_id).await;
    let _ = emby_db::repo::users::delete(&pool, admin_id).await;
}

async fn item_response(request: reqwest::RequestBuilder) -> serde_json::Value {
    let response = request.send().await.unwrap();
    if response.status() != 200 {
        let path = response.url().path().to_owned();
        panic!(
            "GET {path} returned {}: {}",
            response.status(),
            response.text().await.unwrap()
        );
    }
    response.json().await.unwrap()
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn taxonomy_filters_public_ids_before_counting_and_pagination() -> anyhow::Result<()> {
    use crate::common::{empty_media_insert, insert_test_library};
    use emby_db::repo::{items, libraries, users};
    use serde_json::json;

    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let name = format!("facets-{}", uuid::Uuid::new_v4().simple());
    let visible = insert_test_library(&pool, &name, "movies").await;
    let hidden = insert_test_library(&pool, &format!("{name}-hidden"), "movies").await;
    for (label, library) in [
        ("A", visible),
        ("B", visible),
        ("C", visible),
        ("D", hidden),
    ] {
        let value = format!("{label}-{name}");
        let mut film = empty_media_insert(value.clone(), "Movie", library);
        film.path = Some(format!("/media/{value}.mkv"));
        film.people = json!([{"Id": value, "Name": value, "Type": "Actor"}]);
        // IDs are issued for the trimmed labels, including non-ASCII whitespace.
        let padded = format!("\u{3000}{value}\t");
        film.studios = json!([{"Name": padded}]);
        film.genres = json!([padded]);
        film.tags = json!([padded]);
        items::insert(&pool, &film).await?;
    }
    let policy = json!({
        "IsAdministrator": false,
        "EnableAllDevices": true,
        "EnableAllFolders": false,
        "EnabledFolders": [visible.to_string()]
    });
    let viewer = users::insert(&pool, &name, "", &policy, &json!({})).await?;
    let token = app.authenticate_token(&name, &name).await;
    let (owner, owner_token, _) = app
        .create_and_login_user(&pool, &format!("owner-{name}"), true)
        .await;

    // Use each endpoint's own public IDs: numeric people and genres,
    // hashed studios and the literal tag label.
    for endpoint in ["Persons", "Studios", "Genres", "Tags"] {
        let fetch = async |query: &str| {
            item_response(app.get_auth(&format!("/{endpoint}?{query}"), &token)).await
        };
        let all = fetch("SortOrder=Ascending").await;
        assert_eq!(all["TotalRecordCount"], 3, "{endpoint}: {all}");
        let [a, b, c] = all["Items"].as_array().unwrap().as_slice() else {
            panic!("{endpoint}: {all}");
        };
        let [first, second, third] = [a, b, c].map(|item| item["Id"].as_str().unwrap());
        let other =
            item_response(app.get_auth(&format!("/{endpoint}?ParentId={hidden}"), &owner_token))
                .await;
        assert_eq!(other["TotalRecordCount"], 1, "{endpoint}: {other}");
        let private = other["Items"][0]["Id"].as_str().unwrap();
        let missing = if endpoint == "Studios" {
            "0000000000000000"
        } else {
            "2147483647"
        };
        for (query, total, expected) in [
            (format!("Ids={second}"), 1, json!([b])),
            ("Ids=invalid".to_owned(), 0, json!([])),
            (format!("Ids={missing}"), 0, json!([])),
            (format!("Ids={private}"), 0, json!([])),
            (format!("ExcludeItemIds={first},{third}"), 1, json!([b])),
            (
                format!("Ids={first},{second},{private}&ExcludeItemIds={first}"),
                1,
                json!([b]),
            ),
            (
                format!("Ids={second},{third},{second}&StartIndex=1&Limit=1"),
                2,
                json!([c]),
            ),
            (format!("Ids={second}&Limit=0"), 1, json!([])),
        ] {
            let page = fetch(&query).await;
            assert_eq!(
                page["TotalRecordCount"], total,
                "{endpoint}?{query}: {page}"
            );
            assert_eq!(page["Items"], expected, "{endpoint}?{query}");
        }
    }
    users::delete(&pool, viewer).await?;
    users::delete(&pool, owner).await?;
    libraries::delete(&pool, visible).await?;
    libraries::delete(&pool, hidden).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn virtual_episode_pages_exclude_local_and_undated_entries_before_counting() {
    use crate::common::{insert_test_library, insert_test_series_and_episodes, unique_tmdb_id};
    use chrono::{Duration, Utc};
    use emby_db::repo::{episode_catalog, libraries, users};
    use serde_json::json;

    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let name = format!("episodes-{}", uuid::Uuid::new_v4());
    let library = insert_test_library(&pool, &name, "tvshows").await;
    let series_tmdb = unique_tmdb_id();
    let (series, _) = insert_test_series_and_episodes(
        &pool,
        library,
        &name,
        series_tmdb,
        100_000_000,
        &[(1, 2, "Local aired")],
    )
    .await;
    // Local episodes may sit directly on a series or under a season. The
    // parent's index wins over the observed number on a season child.
    let mut season = crate::common::empty_media_insert("Season 1".into(), "Season", library);
    season.is_folder = true;
    season.parent_id = Some(series);
    season.series_id = Some(series);
    season.index_number = Some(1);
    season.path = Some(format!("/media/{name}/Season 1"));
    let season_id = emby_db::repo::items::insert(&pool, &season).await.unwrap();
    let mut future = crate::common::empty_media_insert("Local future".into(), "Episode", library);
    future.parent_id = Some(season_id);
    future.season_id = Some(season_id);
    future.series_id = Some(series);
    future.index_number = Some(6);
    future.path = Some(format!("/media/{name}/Season 1/E06.mkv"));
    emby_db::repo::items::insert(&pool, &future).await.unwrap();
    let (user, token, _) = app.create_and_login_user(&pool, &name, false).await;
    crate::common::set_artwork(
        &pool,
        series,
        &[
            ("Primary", "series-art"),
            ("Thumb", "series-thumb"),
            ("Logo", "series-logo"),
        ],
    )
    .await;
    let now = Utc::now();
    let entries: Vec<_> = (1..=9)
        .map(|number| episode_catalog::RemoteEpisodeCatalogEntry {
            season_number: 1,
            episode_number: number,
            name: Some(format!("Episode {number}")),
            overview: Some("Remote description".into()),
            premiere_date: match number {
                4 => Some(now - Duration::days(2)),
                1..=3 => Some(now - Duration::days(1)),
                8 => Some(now + Duration::days(1)),
                5..=7 => Some(now + Duration::days(2)),
                _ => None,
            },
            production_year: Some(2026),
        })
        .collect();
    let series_entity = emby_db::repo::items::entity_id_for_version(&pool, series)
        .await
        .unwrap()
        .unwrap();
    let series_tmdb_str = series_tmdb.to_string();
    episode_catalog::publish_scraped_catalog(
        &pool,
        series_entity,
        "Tmdb",
        "tmdb",
        &series_tmdb_str,
        &entries,
    )
    .await
    .unwrap();

    let stamps = || {
        sqlx::query_as::<_, (i32, i64)>(
            "SELECT episode_number, xmin::text::bigint FROM remote_episode_catalog
         WHERE series_entity_id=(SELECT entity_id FROM media_versions WHERE id=$1)
         ORDER BY episode_number",
        )
        .bind(series)
        .fetch_all(&pool)
    };
    let before = stamps().await.unwrap();
    let mut edit = entries.clone();
    edit.reverse();
    episode_catalog::publish_scraped_catalog(
        &pool,
        series_entity,
        "Tmdb",
        "tmdb",
        &series_tmdb_str,
        &edit,
    )
    .await
    .unwrap();
    assert_eq!(stamps().await.unwrap(), before);
    edit[1].overview = None;
    edit.remove(0);
    episode_catalog::publish_scraped_catalog(
        &pool,
        series_entity,
        "Tmdb",
        "tmdb",
        &series_tmdb_str,
        &edit,
    )
    .await
    .unwrap();
    let after = stamps().await.unwrap();
    assert_eq!(after.len(), 8);
    assert_eq!(after[..7], before[..7]);
    assert_ne!(after[7], before[7]);
    edit.push(edit[0].clone());
    assert!(
        episode_catalog::publish_scraped_catalog(
            &pool,
            series_entity,
            "Tmdb",
            "tmdb",
            &series_tmdb_str,
            &edit,
        )
        .await
        .is_err()
    );
    assert_eq!(stamps().await.unwrap(), after);
    episode_catalog::publish_scraped_catalog(
        &pool,
        series_entity,
        "Tmdb",
        "tmdb",
        &series_tmdb_str,
        &entries,
    )
    .await
    .unwrap();
    assert_eq!(stamps().await.unwrap()[..7], before[..7]);

    for (kind, expected) in [("Missing", [4, 1, 3]), ("Upcoming", [8, 5, 7])] {
        let url = format!("/Shows/{kind}?ParentId={series}&SortOrder=Descending");
        for (index, number) in expected.into_iter().enumerate() {
            let page =
                item_response(app.get_auth(&format!("{url}&StartIndex={index}&Limit=1"), &token))
                    .await;
            assert_eq!(page["TotalRecordCount"], 3);
            assert_eq!(page["Items"].as_array().unwrap().len(), 1);
            let item = &page["Items"][0];
            assert_eq!(item["IndexNumber"], number);
            assert_eq!(item["ParentIndexNumber"], 1);
            assert_eq!(item["SeriesId"], series.to_string());
            assert_eq!(item["SeriesName"], name);
            assert_eq!(item["Name"], format!("Episode {number}"));
            assert_eq!(item["Overview"], "Remote description");
            assert_eq!(item["Type"], "Episode");
            assert_eq!(item["LocationType"], "Virtual");
            assert_eq!(item["ProviderIds"], json!({}));
            assert!(item.get("Id").is_none());
        }
        for (flags, primary, thumb) in [
            ("EnableImages=false", false, false),
            ("ImageTypeLimit=0", false, false),
            ("EnableImageTypes=Logo", false, false),
            ("EnableImageTypes=primary", true, false),
            ("EnableImageTypes=Thumb", false, true),
            ("EnableImageTypes=Primary,Thumb", true, true),
        ] {
            let page = item_response(app.get_auth(
                &format!("{url}&{flags}&Limit=1&EnableTotalRecordCount=false"),
                &token,
            ))
            .await;
            assert_eq!(page["TotalRecordCount"], 0);
            let item = &page["Items"][0];
            assert_eq!(item["IndexNumber"], expected[0]);
            assert_eq!(
                item.get("SeriesPrimaryImageTag"),
                primary.then(|| json!("series-art")).as_ref()
            );
            assert_eq!(
                item.get("ParentThumbImageTag"),
                thumb.then(|| json!("series-thumb")).as_ref()
            );
            assert_eq!(
                item.get("ParentThumbItemId"),
                thumb.then(|| json!(series.to_string())).as_ref()
            );
        }
        let empty = item_response(app.get_auth(
            &format!("{url}&Limit=0&EnableTotalRecordCount=false"),
            &token,
        ))
        .await;
        assert_eq!(empty, json!({"Items": [], "TotalRecordCount": 0}));
        for bounds in ["StartIndex=3&Limit=1", "StartIndex=0&Limit=0"] {
            let page = item_response(app.get_auth(&format!("{url}&{bounds}"), &token)).await;
            assert_eq!(page, json!({"Items": [], "TotalRecordCount": 3}));
        }
    }
    libraries::delete(&pool, library).await.unwrap();
    users::delete(&pool, user).await.unwrap();
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn virtual_episode_catalog_respects_series_scope_and_local_versions() -> anyhow::Result<()> {
    use crate::common::{
        empty_media_insert, insert_test_library, insert_test_series_and_episodes, unique_tmdb_id,
    };
    use chrono::{Duration, Utc};
    use emby_db::repo::{episode_catalog, items, libraries, users};
    use serde_json::json;

    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let name = format!("catalog-{}", uuid::Uuid::new_v4());
    let visible = insert_test_library(&pool, &name, "tvshows").await;
    let hidden = insert_test_library(&pool, &format!("{name}-private"), "tvshows").await;
    let mut virtual_options = json!({});
    emby_core::virtual_library::VirtualLibraryConfig::write_into_library_options(
        &mut virtual_options,
        &emby_core::virtual_library::VirtualLibraryConfig {
            source_library_ids: vec![visible],
            tags: vec![format!("scoped-{name}")],
            ..Default::default()
        },
    )?;
    let virtual_tv = libraries::insert(
        &pool,
        &format!("{name}-vtv"),
        "tvshows",
        &json!([]),
        &virtual_options,
    )
    .await?;
    let policy = json!({
        "IsAdministrator": false, "EnableAllDevices": true,
        "EnableAllFolders": false, "EnabledFolders": [visible.to_string(), virtual_tv.to_string()]
    });
    let user = users::insert(&pool, &name, "", &policy, &json!({})).await?;
    let token = app.authenticate_token(&name, &name).await;
    let series_tmdb = unique_tmdb_id();
    let (series, local) = insert_test_series_and_episodes(
        &pool,
        visible,
        &name,
        series_tmdb,
        100_000_000,
        &[(1, 1, "First"), (1, 8, "Eighth")],
    )
    .await;
    sqlx::query("UPDATE media_entities SET tags = $1::jsonb WHERE primary_version_id = $2")
        .bind(json!([format!("scoped-{name}")]))
        .bind(series)
        .execute(&pool)
        .await?;
    let mut alternate = empty_media_insert("Eighth".into(), "Episode", visible);
    alternate.parent_id = Some(series);
    alternate.series_id = Some(series);
    alternate.parent_index_number = Some(1);
    alternate.index_number = Some(8);
    let alternate = items::insert(&pool, &alternate).await?;
    assert!(matches!(
        items::merge_versions_into_primary(&pool, local[1], &[alternate]).await?,
        items::MergeVersionsResult::Merged(_)
    ));

    let now = Utc::now();
    let entry = |number, date| episode_catalog::RemoteEpisodeCatalogEntry {
        season_number: 1,
        episode_number: number,
        premiere_date: date,
        name: None,
        overview: None,
        production_year: None,
    };
    let known = [
        entry(4, Some(now - Duration::days(2))),
        entry(10, Some(now + Duration::days(1))),
    ];
    let sibling = async |library| -> anyhow::Result<i64> {
        let tmdb = unique_tmdb_id();
        let (id, _) = insert_test_series_and_episodes(
            &pool,
            library,
            &format!("{name}-{library}"),
            tmdb,
            0,
            &[],
        )
        .await;
        let ent = items::entity_id_for_version(&pool, id).await?.unwrap();
        episode_catalog::publish_scraped_catalog(
            &pool,
            ent,
            "Tmdb",
            "tmdb",
            &tmdb.to_string(),
            &known,
        )
        .await?;
        Ok(id)
    };
    let other = sibling(visible).await?;
    let private = sibling(hidden).await?;
    // A gap in local numbering alone is not evidence of a missing episode.
    for kind in ["Missing", "Upcoming"] {
        let url = format!("/Shows/{kind}?ParentId={series}&UserId={user}");
        let page = item_response(app.get_auth(&url, &token)).await;
        assert_eq!(page, json!({"Items": [], "TotalRecordCount": 0}));
    }
    let mut entries = known.to_vec();
    entries.push(entry(7, None));
    entries.push(entry(8, Some(now - Duration::days(1))));
    let series_ent = items::entity_id_for_version(&pool, series).await?.unwrap();
    episode_catalog::publish_scraped_catalog(
        &pool,
        series_ent,
        "Tmdb",
        "tmdb",
        &series_tmdb.to_string(),
        &entries,
    )
    .await?;

    for (kind, number) in [("Missing", 4), ("Upcoming", 10)] {
        let url = format!("/Shows/{kind}?UserId={user}&EnableImages=false");
        let page = item_response(app.get_auth(&format!("{url}&ParentId={series}"), &token)).await;
        assert_eq!(page["TotalRecordCount"], 1, "{kind}: {page}");
        let item = &page["Items"][0];
        assert_eq!(item["SeriesId"], series.to_string());
        assert_eq!(item["IndexNumber"], number);
        assert_eq!(item["LocationType"], "Virtual");
        for field in [
            "Id",
            "Path",
            "MediaSources",
            "MediaStreams",
            "PlayAccess",
            "Name",
            "Overview",
        ] {
            assert!(item.get(field).is_none(), "{field}: {item}");
        }
        let all = item_response(app.get_auth(&url, &token)).await;
        assert_eq!(all["TotalRecordCount"], 2, "{kind}: {all}");
        for id in [series, other] {
            let key = id.to_string();
            assert!(
                all["Items"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|item| item["SeriesId"] == key)
            );
        }
        let hidden_url = format!("{url}&ParentId={private}");
        assert_eq!(
            app.get_auth(&hidden_url, &token).send().await?.status(),
            404
        );

        // M5-P2-1: Physical library ParentId scopes to that library, unauthorized
        // physical library returns empty, and virtual library ParentId constrains
        // strictly to matched Series (never expanding to unmatched siblings).
        let by_phys =
            item_response(app.get_auth(&format!("{url}&ParentId={visible}"), &token)).await;
        assert_eq!(by_phys["TotalRecordCount"], 2, "{kind} phys: {by_phys}");

        let by_hidden_lib =
            item_response(app.get_auth(&format!("{url}&ParentId={hidden}"), &token)).await;
        assert_eq!(by_hidden_lib, json!({"Items": [], "TotalRecordCount": 0}));

        let by_vlib =
            item_response(app.get_auth(&format!("{url}&ParentId={virtual_tv}"), &token)).await;
        assert_eq!(by_vlib["TotalRecordCount"], 1, "{kind} vlib: {by_vlib}");
        assert_eq!(by_vlib["Items"][0]["SeriesId"], series.to_string());
        assert_eq!(by_vlib["Items"][0]["IndexNumber"], number);
    }
    users::delete(&pool, user).await?;
    libraries::delete(&pool, virtual_tv).await?;
    libraries::delete(&pool, visible).await?;
    libraries::delete(&pool, hidden).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn box_set_pages_apply_compact_search_visibility_and_favorites_before_paging() {
    use crate::common::{insert_test_library, insert_test_series_and_episodes, unique_tmdb_id};
    use emby_db::repo::{collections, libraries, users};

    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let name = format!("boxes-{}", uuid::Uuid::new_v4());
    let library = insert_test_library(&pool, &name, "tvshows").await;
    let (series, _) =
        insert_test_series_and_episodes(&pool, library, &name, unique_tmdb_id(), 0, &[]).await;
    let (user, token, _) = app.create_and_login_user(&pool, &name, false).await;
    let mut ids = Vec::new();
    for (suffix, members) in [("A", vec![]), ("B", vec![series]), ("C", vec![series])] {
        let id = collections::insert_with_items(
            &pool,
            &format!("三体黑暗森林 {suffix} {name}"),
            None,
            &members,
            false,
        )
        .await
        .unwrap();
        ids.push(id);
    }
    collections::set_favorite(&pool, user, ids[2], true)
        .await
        .unwrap();
    let url = format!(
        "/Users/{user}/Items?Recursive=true&IncludeItemTypes=BoxSet&Ids={},{},{}&SortBy=IsFavoriteOrLiked,SortName&SortOrder=Descending,Ascending",
        ids[0], ids[1], ids[2]
    );
    for (index, id) in [ids[2], ids[1]].into_iter().enumerate() {
        for show_user_data in [true, false] {
            let page = item_response(
                app.get_auth(
                    &format!("{url}&StartIndex={index}&Limit=1&EnableUserData={show_user_data}"),
                    &token,
                )
                .query(&[("SearchTerm", "三体 黑暗森林")]),
            )
            .await;
            assert_eq!(page["TotalRecordCount"], 2);
            assert_eq!(page["Items"].as_array().unwrap().len(), 1);
            let item = &page["Items"][0];
            assert_eq!(item["Id"], id.to_string());
            if show_user_data {
                assert_eq!(item["UserData"]["IsFavorite"], index == 0);
            } else {
                assert!(item.get("UserData").is_none());
            }
        }
    }
    let filtered = item_response(app.get_auth(
        &format!("{url}&IsFavorite=true&ListItemIds={series}&Limit=0"),
        &token,
    ))
    .await;
    assert_eq!(filtered["TotalRecordCount"], 1);
    assert!(filtered["Items"].as_array().unwrap().is_empty());
    for id in ids {
        collections::delete(&pool, id).await.unwrap();
    }
    libraries::delete(&pool, library).await.unwrap();
    users::delete(&pool, user).await.unwrap();
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn box_set_membership_changes_advance_modified_time_and_etag_only_once() {
    use crate::common::{insert_test_library, insert_test_series_and_episodes, unique_tmdb_id};
    use emby_db::repo::{collections, libraries, users};

    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let name = format!("etag-{}", uuid::Uuid::new_v4());
    let library = insert_test_library(&pool, &name, "tvshows").await;
    let (series, _) =
        insert_test_series_and_episodes(&pool, library, &name, unique_tmdb_id(), 0, &[]).await;
    let (user, token, _) = app.create_and_login_user(&pool, &name, true).await;
    let id = collections::insert(&pool, &name, None, false)
        .await
        .unwrap();
    let detail = format!("/Users/{user}/Items/{id}");
    let members = format!("/Collections/{id}/Items?Ids={series}");
    // Simulate a previous writer with a later timestamp. Commits still
    // advance the ETag, while replayed no-ops must not touch the parent.
    sqlx::query("UPDATE collections SET date_modified = now() + interval '1 day' WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
    let mut before = item_response(app.get_auth(&detail, &token)).await;
    assert!(before["Etag"].is_string());
    let mut modified = collections::get_by_id(&pool, id)
        .await
        .unwrap()
        .unwrap()
        .date_modified;
    for (add, changed) in [(true, true), (true, false), (false, true), (false, false)] {
        let request = if add {
            app.post_auth(&members, &token)
        } else {
            app.delete_auth(&members, &token)
        };
        assert_eq!(request.send().await.unwrap().status(), 204);
        let after = item_response(app.get_auth(&detail, &token)).await;
        let row = collections::get_by_id(&pool, id).await.unwrap().unwrap();
        assert_eq!(after["ChildCount"], if add { 1 } else { 0 });
        if changed {
            assert!(row.date_modified > modified);
            assert_ne!(after["Etag"], before["Etag"]);
        } else {
            assert_eq!(row.date_modified, modified);
            assert_eq!(after["Etag"], before["Etag"]);
        }
        modified = row.date_modified;
        before = after;
    }
    collections::delete(&pool, id).await.unwrap();
    libraries::delete(&pool, library).await.unwrap();
    users::delete(&pool, user).await.unwrap();
}

async fn check_directory_detachment(
    app: &TestApp,
    pool: &sqlx::PgPool,
    token: &str,
    user: uuid::Uuid,
) {
    use crate::common::{content_for_version, empty_media_insert, unique_tmdb_id};
    use emby_db::repo::{items, libraries, playstate};
    use serde_json::json;
    use std::path::Path;

    let root = tempfile::tempdir().unwrap();
    let parent = root.path().join("movies%_");
    let nested = parent.join("archive");
    let sibling = root.path().join("movies%_HD");
    for dir in [&nested, &sibling] {
        tokio::fs::create_dir_all(dir).await.unwrap();
    }
    let roots = json!([parent, nested, sibling]);
    let name = format!("detach-{}", uuid::Uuid::new_v4());
    let created = app
        .post_auth("/Library/VirtualFolders", token)
        .json(&json!({"Name":name, "Paths":roots, "LibraryOptions":{"LinlangDeepDelete":true}}))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 204);
    let library = libraries::get_all(pool)
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.name == name)
        .unwrap()
        .id;
    let remove = |path: &Path, refresh: bool| {
        app.post_auth("/Library/VirtualFolders/Paths/Delete", token)
            .json(&json!({"Id":library, "Path":path, "RefreshLibrary":refresh}))
    };
    let mut movie = empty_media_insert("Shared".into(), "Movie", library);
    movie.run_time_ticks = Some(80_000_000_000);
    movie.provider_ids = json!({"Tmdb": unique_tmdb_id().to_string()});
    let mut ids = Vec::new();
    for dir in [&parent, &nested, &sibling] {
        let path = dir.join("Shared.mkv");
        tokio::fs::write(&path, b"media").await.unwrap();
        movie.path = Some(path.to_str().unwrap().into());
        ids.push(items::insert(pool, &movie).await.unwrap());
    }
    let [first, second, last]: [i64; 3] = ids.try_into().unwrap();
    let sidecar = parent.join("Shared.zh.srt");
    tokio::fs::write(&sidecar, b"local").await.unwrap();
    let upload = async |version: i64| {
        let result = item_response(
            app.post_auth(&format!("/Items/{version}/Subtitles"), token)
                .body("1\n00:00:00,000 --> 00:00:01,000\nUploaded\n"),
        )
        .await;
        assert_eq!(result["ItemId"], version.to_string());
        result["Path"].as_str().unwrap().to_owned()
    };
    let detached_subtitle = upload(first).await;
    let retained_subtitle = upload(second).await;
    let content = content_for_version(pool, first).await;
    playstate::update_from_user_data(pool, user, first, Some(42_000_000_000), Some(false), None)
        .await
        .unwrap();
    // A legacy row outside today's roots must not match an unescaped LIKE pattern.
    let mut unrelated = empty_media_insert("Other".into(), "Movie", library);
    unrelated.path = Some(
        root.path()
            .join("moviesXYZ/Other.mkv")
            .to_str()
            .unwrap()
            .into(),
    );
    let other = items::insert(pool, &unrelated).await.unwrap();

    let import = app.state.indexing.begin_library_import(library);
    assert_eq!(remove(&parent, true).send().await.unwrap().status(), 409);
    drop(import);
    assert!(tokio::fs::try_exists(&detached_subtitle).await.unwrap());
    assert_eq!(
        libraries::get_by_id(pool, library)
            .await
            .unwrap()
            .unwrap()
            .paths,
        roots
    );
    let mut messages = app.state.ws_broadcast_tx.subscribe();
    assert_eq!(remove(&parent, true).send().await.unwrap().status(), 204);
    let changed: serde_json::Value = serde_json::from_str(&messages.try_recv().unwrap()).unwrap();
    assert_eq!(changed["Data"]["ItemsRemoved"], json!([first.to_string()]));
    assert!(!tokio::fs::try_exists(&detached_subtitle).await.unwrap());
    assert!(tokio::fs::try_exists(&retained_subtitle).await.unwrap());
    assert_eq!(tokio::fs::read(&sidecar).await.unwrap(), b"local");
    assert_eq!(remove(&parent, true).send().await.unwrap().status(), 204);
    assert!(messages.try_recv().is_err());
    assert!(items::get_by_id(pool, first).await.unwrap().is_none());
    assert_eq!(content_for_version(pool, second).await, content);
    assert_eq!(content_for_version(pool, last).await, content);
    assert_eq!(
        libraries::get_by_id(pool, library)
            .await
            .unwrap()
            .unwrap()
            .paths,
        json!([nested, sibling])
    );

    // The flag controls additional discovery, never the committed scope of the library.
    assert_eq!(remove(&nested, false).send().await.unwrap().status(), 204);
    assert!(!tokio::fs::try_exists(&retained_subtitle).await.unwrap());
    assert!(items::get_by_id(pool, second).await.unwrap().is_none());
    let progress = playstate::get(pool, user, last).await.unwrap().unwrap();
    assert_eq!(progress.playback_position_ticks, 42_000_000_000);
    assert_eq!(remove(&sibling, true).send().await.unwrap().status(), 204);
    assert!(items::get_by_id(pool, last).await.unwrap().is_none());
    assert!(items::get_by_id(pool, other).await.unwrap().is_some());
    let empty = libraries::get_by_id(pool, library).await.unwrap().unwrap();
    assert_eq!(empty.paths, json!([]));
    assert_eq!(empty.options["PathInfos"], json!([]));
    for dir in [&parent, &nested, &sibling] {
        assert_eq!(
            tokio::fs::read(dir.join("Shared.mkv")).await.unwrap(),
            b"media"
        );
    }

    let added = app
        .post_auth("/Library/VirtualFolders/Paths", token)
        .json(&json!({"Id":library,"Path":sibling}))
        .send()
        .await
        .unwrap();
    assert_eq!(added.status(), 204);
    let restored = items::insert(pool, &movie).await.unwrap();
    assert_eq!(content_for_version(pool, restored).await, content);
    assert_eq!(
        playstate::get(pool, user, restored)
            .await
            .unwrap()
            .unwrap()
            .playback_position_ticks,
        42_000_000_000
    );
    libraries::delete(pool, library).await.unwrap();
}

async fn check_tv_directory_detachment(app: &TestApp, pool: &sqlx::PgPool, token: &str) {
    use crate::common::empty_media_insert;
    use emby_db::repo::{items, libraries};
    use serde_json::json;
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let child = path.join("Show");
    let id = libraries::insert(
        pool,
        &format!("show-{}", uuid::Uuid::new_v4()),
        "tvshows",
        &json!([path, child]),
        &json!({}),
    )
    .await
    .unwrap();
    let mut show = empty_media_insert("Show".into(), "Series", id);
    show.is_synthetic = true;
    show.is_folder = true;
    show.path = Some(child.to_str().unwrap().into());
    let series = items::insert(pool, &show).await.unwrap();
    let mut season = empty_media_insert("Season".into(), "Season", id);
    season.is_synthetic = true;
    season.is_folder = true;
    season.series_id = Some(series);
    season.parent_id = Some(series);
    season.index_number = Some(1);
    let season_id = items::insert(pool, &season).await.unwrap();
    let mut episode = empty_media_insert("Pilot".into(), "Episode", id);
    episode.path = Some(child.join("S01E01.mkv").to_str().unwrap().into());
    episode.series_id = Some(series);
    episode.parent_id = Some(season_id);
    episode.season_id = Some(season_id);
    episode.parent_index_number = Some(1);
    episode.index_number = Some(1);
    let episode_id = items::insert(pool, &episode).await.unwrap();
    for (removed, covered) in [(child.as_path(), true), (path, false)] {
        let response = app
            .post_auth("/Library/VirtualFolders/Paths/Delete", token)
            .json(&json!({"Id":id, "Path":removed, "RefreshLibrary":true}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 204);
        for version in [series, season_id, episode_id] {
            assert_eq!(
                items::get_by_id(pool, version).await.unwrap().is_some(),
                covered
            );
        }
    }
    libraries::delete(pool, id).await.unwrap();
}

async fn check_folder_creation_and_mount_edits(
    app: &TestApp,
    pool: &sqlx::PgPool,
    token: &str,
    user: uuid::Uuid,
) {
    use emby_db::repo::libraries;
    use serde_json::json;
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let name = format!("mount-{}", uuid::Uuid::new_v4());
    let create = |info| {
        app.post_auth("/Library/VirtualFolders", token)
            .json(&json!({
                "Name": name, "Paths":[path], "RefreshLibrary":false,
                "LibraryOptions":{"LinlangSystemBoxsets":true, "PathInfos":[info]}
            }))
    };
    let wrong = json!({"Path":"/other", "Password":"fixture"});
    assert_eq!(create(wrong).send().await.unwrap().status(), 400);
    let alias = path.join(".");
    let duplicate = app
        .post_auth("/Library/VirtualFolders", token)
        .json(&json!({"Name":name, "Paths":[path, alias]}))
        .send()
        .await
        .unwrap();
    assert_eq!(duplicate.status(), 400);
    let mount = json!({"Path":path, "NetworkPath":"//test/share", "Username":"reader", "Password":"fixture"});
    assert_eq!(create(mount.clone()).send().await.unwrap().status(), 204);
    let folders = item_response(app.get_auth("/Library/VirtualFolders/Query", token)).await;
    let rows = folders["Items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["Name"] == name)
        .collect::<Vec<_>>();
    assert_eq!(rows.len(), 1);
    let public = &rows[0]["LibraryOptions"];
    assert_eq!(
        public["PathInfos"],
        json!([{"Path":path,"NetworkPath":"//test/share"}])
    );
    assert!(public.get("LinlangSystemBoxsets").is_none());
    let id = rows[0]["Id"].as_str().unwrap().parse::<i64>().unwrap();
    let views = format!("/Users/{user}/Views");
    let public_id = id.to_string();
    let view_name = |body: serde_json::Value| {
        body["Items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|view| view["Id"] == public_id)
            .map(|view| view["Name"].clone())
    };
    assert_eq!(
        view_name(item_response(app.get_auth(&views, token)).await),
        Some(json!(name))
    );
    let read = || libraries::get_by_id(pool, id);
    let rename = |body| {
        app.post_auth("/Library/VirtualFolders/Name", token)
            .json(&body)
    };
    for body in [
        json!({"Id":id}),
        json!({"Id":id, "NewName":""}),
        json!({"Id":id, "NewName":"   "}),
        json!({"Id":id, "NewName":42}),
    ] {
        assert_eq!(rename(body).send().await.unwrap().status(), 400);
    }
    assert_eq!(read().await.unwrap().unwrap().name, name);
    let renamed = rename(json!({"Id":id,"NewName":"updated mount"}))
        .send()
        .await
        .unwrap();
    assert_eq!(renamed.status(), 204);
    assert_eq!(
        view_name(item_response(app.get_auth(&views, token)).await),
        Some(json!("updated mount"))
    );
    for duplicate in [path, alias.as_path()] {
        let response = app
            .post_auth("/Library/VirtualFolders/Paths", token)
            .json(&json!({"Id":id,"Path":duplicate}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 400);
    }
    let missing = app
        .post_auth("/Library/VirtualFolders/Paths/Delete", token)
        .json(&json!({"Id":id, "Path":alias}))
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), 204);
    let row = read().await.unwrap().unwrap();
    assert_eq!(row.paths, json!([path]));
    assert_eq!(row.options["PathInfos"], json!([mount]));
    let update = |password| {
        app.post_auth("/Library/VirtualFolders/Paths/Update", token)
            .json(&json!({"Id":id,"PathInfo":{"Path":path,"Password":password}}))
    };
    assert_eq!(update(json!(42)).send().await.unwrap().status(), 400);
    assert_eq!(
        read().await.unwrap().unwrap().options["PathInfos"],
        json!([mount])
    );
    assert_eq!(update(json!("new")).send().await.unwrap().status(), 204);
    let row = read().await.unwrap().unwrap();
    let mut changed = mount;
    changed["Password"] = json!("new");
    assert_eq!(row.options["PathInfos"], json!([changed]));
    for _ in 0..2 {
        let response = app
            .post_auth("/Library/VirtualFolders/Paths/Delete", token)
            .json(&json!({"Id":id.to_string(),"Path":path,"RefreshLibrary":false}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 204);
        let row = read().await.unwrap().unwrap();
        assert_eq!(row.paths, json!([]));
        assert_eq!(row.options["PathInfos"], json!([]));
    }
    let response = app
        .delete_auth(&format!("/Library/VirtualFolders?Id={id}"), token)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 204);
    assert!(read().await.unwrap().is_none());
    assert_eq!(
        view_name(item_response(app.get_auth(&views, token)).await),
        None
    );
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn public_library_options_update_retains_import_marker_and_path_credentials() {
    use emby_db::repo::{libraries, users};
    use serde_json::json;

    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let name = format!("import-{}", uuid::Uuid::new_v4());
    let (user, token, _) = app.create_and_login_user(&pool, &name, true).await;
    check_folder_creation_and_mount_edits(&app, &pool, &token, user).await;
    check_directory_detachment(&app, &pool, &token, user).await;
    check_tv_directory_detachment(&app, &pool, &token).await;
    let original = json!({
        "LinlangEmbyImport": {"ServerId": "source", "LibraryId": "42", "ItemId": "17"},
        "PathInfos": [{"Path": "/media", "Username": "reader", "Password": "fixture"}],
        "EnableRealtimeMonitor": true
    });
    let id = libraries::insert(&pool, &name, "movies", &json!(["/media"]), &original)
        .await
        .unwrap();
    let other = format!("other-{name}");
    for bad in [
        json!(false),
        json!([]),
        json!(null),
        json!({"EnableMarkerDetection": "false"}),
        json!({"ThumbnailImagesIntervalSeconds": 30}),
    ] {
        let create = app
            .post_auth("/Library/VirtualFolders", &token)
            .json(&json!({"Name":other, "LibraryOptions":bad}))
            .send()
            .await
            .unwrap();
        assert_eq!(create.status(), 400);
        let response = app
            .post_auth("/Library/VirtualFolders/LibraryOptions", &token)
            .json(&json!({"Id":id,"LibraryOptions":bad}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 400);
        assert_eq!(
            libraries::get_by_id(&pool, id)
                .await
                .unwrap()
                .unwrap()
                .options,
            original
        );
    }
    let create = app
        .post_auth("/Library/VirtualFolders", &token)
        .json(&json!({
            "Name":other, "LibraryOptions":{"ThumbnailImagesIntervalSeconds":10}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(create.status(), 204);
    for options in [
        json!({"EnableRealtimeMonitor": false, "ThumbnailImagesIntervalSeconds": -1}),
        json!({"EnableRealtimeMonitor": false, "LinlangEmbyImport": {"LibraryId": "other"}}),
    ] {
        let response = app
            .post_auth("/Library/VirtualFolders/LibraryOptions", &token)
            .json(&json!({"Id": id.to_string(), "LibraryOptions": options}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 204);
        let updated = libraries::get_by_id(&pool, id)
            .await
            .unwrap()
            .unwrap()
            .options;
        assert_eq!(updated["LinlangEmbyImport"], original["LinlangEmbyImport"]);
        assert_eq!(updated["PathInfos"], original["PathInfos"]);
        assert_eq!(updated["EnableRealtimeMonitor"], false);
    }
    let payload = item_response(app.get_auth("/Linlang/Enhancements", &token)).await;
    let entries = payload["Libraries"].as_array().unwrap();
    let siblings: Vec<_> = entries.iter().filter(|row| row["Name"] == other).collect();
    assert_eq!(siblings.len(), 1);
    assert_eq!(siblings[0]["ThumbnailIntervalSeconds"], 10);
    let current = entries.iter().find(|row| row["Name"] == name).unwrap();
    assert_eq!(current["ThumbnailIntervalSeconds"], -1);
    let sibling_id = siblings[0]["Id"].as_str().unwrap().parse::<i64>().unwrap();
    libraries::delete(&pool, sibling_id).await.unwrap();
    libraries::delete(&pool, id).await.unwrap();
    users::delete(&pool, user).await.unwrap();
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn show_episodes_lite_fast_path_preserves_parity_and_rich_fields() {
    use crate::common::{empty_media_insert, insert_test_library, unique_tmdb_id};
    use emby_db::repo::{items, libraries, users};
    use serde_json::{Value, json};

    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let name = format!("ep-fast-{}", uuid::Uuid::new_v4().simple());
    let tmdb = unique_tmdb_id();
    let library = insert_test_library(&pool, &name, "tvshows").await;
    let (user_id, token, _) = app.create_and_login_user(&pool, &name, true).await;

    let mut series_insert = empty_media_insert(format!("Show {name}"), "Series", library);
    series_insert.is_folder = true;
    series_insert.path = Some(format!("/media/{name}"));
    series_insert.provider_ids = json!({ "Tmdb": tmdb.to_string() });
    let series_id = items::insert(&pool, &series_insert).await.unwrap();
    crate::common::set_artwork(
        &pool,
        series_id,
        &[
            ("Primary", "series-primary-tag"),
            ("Logo", "series-logo-tag"),
            ("Backdrop", "series-bd-1"),
        ],
    )
    .await;

    let mut season1_insert = empty_media_insert("Season 1".into(), "Season", library);
    season1_insert.is_folder = true;
    season1_insert.path = Some(format!("/media/{name}/Season 1"));
    season1_insert.parent_id = Some(series_id);
    season1_insert.series_id = Some(series_id);
    season1_insert.index_number = Some(1);
    season1_insert.tags = json!(["private-season"]);
    let season1_id = items::insert(&pool, &season1_insert).await.unwrap();

    let mut season2_insert = empty_media_insert("Season 2".into(), "Season", library);
    season2_insert.is_folder = true;
    season2_insert.path = Some(format!("/media/{name}/Season 2"));
    season2_insert.parent_id = Some(series_id);
    season2_insert.series_id = Some(series_id);
    season2_insert.index_number = Some(2);
    let season2_id = items::insert(&pool, &season2_insert).await.unwrap();

    // Insert out of natural order to confirm (ParentIndexNumber, IndexNumber, SortName) sorting.
    let mut ep_s2e1_insert = empty_media_insert("Season 2 Premiere".into(), "Episode", library);
    ep_s2e1_insert.parent_id = Some(season2_id);
    ep_s2e1_insert.series_id = Some(series_id);
    ep_s2e1_insert.season_id = Some(season2_id);
    ep_s2e1_insert.parent_index_number = Some(2);
    ep_s2e1_insert.index_number = Some(1);
    ep_s2e1_insert.path = Some(format!("/media/{name}/S02E01.mkv"));
    ep_s2e1_insert.overview = Some("Episode 2-1 overview".into());
    ep_s2e1_insert.run_time_ticks = Some(27_000_000_000);
    ep_s2e1_insert.width = Some(1920);
    ep_s2e1_insert.height = Some(1080);
    let ep_s2e1 = items::insert(&pool, &ep_s2e1_insert).await.unwrap();
    crate::common::set_artwork(&pool, ep_s2e1, &[("Primary", "ep-s2e1-tag")]).await;

    let mut ep_s1e2_insert = empty_media_insert("Second Chapter".into(), "Episode", library);
    ep_s1e2_insert.parent_id = Some(season1_id);
    ep_s1e2_insert.series_id = Some(series_id);
    ep_s1e2_insert.season_id = Some(season1_id);
    ep_s1e2_insert.parent_index_number = Some(1);
    ep_s1e2_insert.index_number = Some(2);
    ep_s1e2_insert.path = Some(format!("/media/{name}/S01E02.mkv"));
    ep_s1e2_insert.overview = Some("Episode 1-2 overview".into());
    ep_s1e2_insert.run_time_ticks = Some(24_000_000_000);
    ep_s1e2_insert.width = Some(1920);
    ep_s1e2_insert.height = Some(1080);
    ep_s1e2_insert.container = Some("mkv".into());
    ep_s1e2_insert.size = Some(1_200_000_000);
    ep_s1e2_insert.media_sources = json!([{
        "Container": "mkv",
        "RunTimeTicks": 25_000_000_000_i64,
        "Bitrate": 8_500_000,
        "Size": 1_200_000_000_i64
    }]);
    ep_s1e2_insert.media_streams = json!([
        {
            "Index": 0,
            "Type": "Video",
            "Codec": "h264",
            "Width": 1920,
            "Height": 1080,
            "BitRate": 8_000_000,
            "RealFrameRate": 23.976
        },
        {
            "Index": 1,
            "Type": "Audio",
            "Codec": "aac",
            "Language": "chi",
            "Channels": 2,
            "BitRate": 500_000,
            "IsDefault": true
        }
    ]);
    ep_s1e2_insert.people = json!([{
        "Name": "Lead Actor",
        "Id": format!("tmdb:person:{tmdb}"),
        "Role": "Protagonist",
        "Type": "Actor",
    }]);
    ep_s1e2_insert.chapters = json!([
        { "StartPositionTicks": 0, "Name": "Opening" },
        { "StartPositionTicks": 900_000_000_i64, "Name": "Main" }
    ]);
    let ep_s1e2 = items::insert(&pool, &ep_s1e2_insert).await.unwrap();
    sqlx::query(
        "UPDATE people SET primary_image_tag = 'actor-portrait-tag' WHERE identity_key = $1",
    )
    .bind(format!("tmdb:person:{tmdb}"))
    .execute(&pool)
    .await
    .unwrap();
    crate::common::set_artwork(&pool, ep_s1e2, &[("Primary", "ep-s1e2-tag")]).await;

    let mut ep_s1e1_v1_insert = empty_media_insert("First Chapter".into(), "Episode", library);
    ep_s1e1_v1_insert.parent_id = Some(season1_id);
    ep_s1e1_v1_insert.series_id = Some(series_id);
    ep_s1e1_v1_insert.season_id = Some(season1_id);
    ep_s1e1_v1_insert.parent_index_number = Some(1);
    ep_s1e1_v1_insert.index_number = Some(1);
    ep_s1e1_v1_insert.path = Some(format!("/media/{name}/S01E01.1080p.mkv"));
    ep_s1e1_v1_insert.overview = Some("Episode 1-1 overview".into());
    ep_s1e1_v1_insert.run_time_ticks = Some(26_000_000_000);
    ep_s1e1_v1_insert.width = Some(1920);
    ep_s1e1_v1_insert.height = Some(1080);
    let ep_s1e1_v1 = items::insert(&pool, &ep_s1e1_v1_insert).await.unwrap();
    crate::common::set_artwork(&pool, ep_s1e1_v1, &[("Primary", "ep-s1e1-tag")]).await;

    let mut ep_s1e1_v2_insert = empty_media_insert("First Chapter".into(), "Episode", library);
    ep_s1e1_v2_insert.parent_id = Some(season1_id);
    ep_s1e1_v2_insert.series_id = Some(series_id);
    ep_s1e1_v2_insert.season_id = Some(season1_id);
    ep_s1e1_v2_insert.parent_index_number = Some(1);
    ep_s1e1_v2_insert.index_number = Some(1);
    ep_s1e1_v2_insert.path = Some(format!("/media/{name}/S01E01.4K.mkv"));
    ep_s1e1_v2_insert.run_time_ticks = Some(26_000_000_000);
    let ep_s1e1_v2 = items::insert(&pool, &ep_s1e1_v2_insert).await.unwrap();
    items::merge_versions_into_primary(&pool, ep_s1e1_v1, &[ep_s1e1_v2])
        .await
        .unwrap();

    // STRM episode whose duration lives only in media_sources[0].RunTimeTicks
    // (no duration hint or size) plus partial playback progress.
    let mut ep_s1e3_strm_insert = empty_media_insert("Third STRM".into(), "Episode", library);
    ep_s1e3_strm_insert.parent_id = Some(season1_id);
    ep_s1e3_strm_insert.series_id = Some(series_id);
    ep_s1e3_strm_insert.season_id = Some(season1_id);
    ep_s1e3_strm_insert.parent_index_number = Some(1);
    ep_s1e3_strm_insert.index_number = Some(3);
    ep_s1e3_strm_insert.path = Some(format!("/media/{name}/S01E03.strm"));
    ep_s1e3_strm_insert.overview = Some("Episode 1-3 STRM overview".into());
    ep_s1e3_strm_insert.container = Some("strm".into());
    ep_s1e3_strm_insert.media_sources = json!([{
        "Container": "mp4",
        "RunTimeTicks": 30_000_000_000_i64
    }]);
    let ep_s1e3_strm = items::insert(&pool, &ep_s1e3_strm_insert).await.unwrap();
    emby_db::repo::playstate::update_from_user_data(
        &pool,
        user_id,
        ep_s1e3_strm,
        Some(6_000_000_000),
        Some(false),
        None,
    )
    .await
    .unwrap();

    // Verify direct DB parity between query_episode_page and query_items.
    let db_query = items::ItemQuery {
        item_type: Some("Episode".into()),
        series_id: Some(series_id),
        library_ids: Some(vec![library]),
        sort_by: Some("ParentIndexNumber".into()),
        sort_order: Some("Ascending".into()),
        collapse_media_versions: true,
        ..Default::default()
    };
    let lite_res = items::query_episode_page(
        &pool,
        &items::ItemQuery {
            fields: items::MediaItemFields::BASIC,
            ..db_query.clone()
        },
    )
    .await
    .unwrap();
    let full_res = items::query_items(&pool, &db_query).await.unwrap();
    assert_eq!(lite_res.total_count, 4);
    assert_eq!(lite_res.total_count, full_res.total_count);
    let lite_ids: Vec<i64> = lite_res.items.iter().map(|r| r.id).collect();
    let full_ids: Vec<i64> = full_res.items.iter().map(|r| r.id).collect();
    assert_eq!(lite_ids, full_ids);
    assert_eq!(lite_ids, vec![ep_s1e1_v1, ep_s1e2, ep_s1e3_strm, ep_s2e1]);
    assert_eq!(lite_res.items[1].run_time_ticks, Some(25_000_000_000));
    assert_eq!(lite_res.items[2].run_time_ticks, Some(30_000_000_000));
    assert_eq!(lite_res.items[1].people, json!([]));
    assert_eq!(lite_res.items[1].media_sources, json!([]));
    assert_eq!(lite_res.items[1].media_streams, json!([]));
    assert_eq!(lite_res.items[1].chapters, json!([]));

    for (offset, expected) in [season2_id, season1_id].into_iter().enumerate() {
        let url = format!(
            "/Shows/{series_id}/Seasons?Ids={season2_id},{season2_id},{season1_id}&StartIndex={offset}&Limit=1"
        );
        let page = item_response(app.get_auth(&url, &token)).await;
        assert_eq!(page["TotalRecordCount"], 2, "{url} -> {page}");
        assert_eq!(page["Items"][0]["Id"], expected.to_string());
    }
    let missing =
        item_response(app.get_auth(&format!("/Shows/{series_id}/Episodes?Ids=1,2,3"), &token))
            .await;
    assert_eq!(missing["TotalRecordCount"], 0);
    assert_eq!(missing["Items"], json!([]));

    // 1. Standard episode browse uses lite fast path + preloaded Series artwork and preserves exact parity.
    let lite_page: Value = item_response(app.get_auth(
        &format!(
            "/Shows/{series_id}/Episodes?UserId={user_id}&Fields=Overview,PrimaryImageAspectRatio"
        ),
        &token,
    ))
    .await;
    assert_eq!(lite_page["TotalRecordCount"], 4);
    let lite_items = lite_page["Items"].as_array().unwrap();
    assert_eq!(lite_items.len(), 4);
    let page_ids: Vec<String> = lite_items
        .iter()
        .map(|item| item["Id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        page_ids,
        vec![
            ep_s1e1_v1.to_string(),
            ep_s1e2.to_string(),
            ep_s1e3_strm.to_string(),
            ep_s2e1.to_string(),
        ]
    );
    let ep2 = &lite_items[1];
    assert_eq!(ep2["Overview"], "Episode 1-2 overview");
    assert_eq!(ep2["RunTimeTicks"], 25_000_000_000_i64);
    assert_eq!(ep2["SeriesName"], format!("Show {name}"));
    assert_eq!(ep2["SeriesPrimaryImageTag"], "series-primary-tag");
    assert_eq!(ep2["ParentLogoImageTag"], "series-logo-tag");
    assert_eq!(ep2["ParentBackdropImageTags"], json!(["series-bd-1"]));
    // Disabling images applies to the preloaded parent as well as the episodes.
    let no_art = item_response(app.get_auth(
        &format!(
            "/Shows/{series_id}/Episodes?UserId={user_id}&Fields=Overview,PrimaryImageAspectRatio&EnableImages=false"
        ),
        &token,
    ))
    .await;
    let plain = &no_art["Items"][1];
    for key in ["Id", "SeriesName", "SeasonName", "Overview", "UserData"] {
        assert_eq!(plain[key], ep2[key], "{key}");
    }
    for key in [
        "ImageTags",
        "BackdropImageTags",
        "SeriesPrimaryImageTag",
        "ParentLogoImageTag",
        "ParentBackdropImageTags",
    ] {
        assert!(plain.get(key).is_none(), "{key}: {plain}");
    }
    assert_eq!(ep2["UserData"]["Played"], false);
    assert_eq!(ep2["UserData"]["PlaybackPositionTicks"], 0);
    // STRM episode must preserve RunTimeTicks and PlayedPercentage on lite projection.
    let ep3_strm = &lite_items[2];
    assert_eq!(ep3_strm["RunTimeTicks"], 30_000_000_000_i64);
    assert_eq!(
        ep3_strm["UserData"]["PlaybackPositionTicks"],
        6_000_000_000_i64
    );
    assert!(
        ep3_strm["UserData"]["PlayedPercentage"]
            .as_f64()
            .is_some_and(|pct| (pct - 20.0).abs() < 0.01),
        "STRM episode must preserve PlayedPercentage: {ep3_strm:#}"
    );

    // Exact JSON parity against the full query_items path (adding LockedFields bypasses lite SQL).
    let mut full_parity_page: Value = item_response(app.get_auth(
        &format!(
            "/Shows/{series_id}/Episodes?UserId={user_id}&Fields=Overview,PrimaryImageAspectRatio,LockedFields"
        ),
        &token,
    ))
    .await;
    for item in full_parity_page["Items"].as_array_mut().unwrap() {
        item.as_object_mut().unwrap().remove("LockedFields");
    }
    assert_eq!(lite_page, full_parity_page);

    // Verify season-scoped and paginated lite queries keep accurate totals and ordering.
    let season1_page: Value = item_response(app.get_auth(
        &format!(
            "/Shows/{series_id}/Episodes?UserId={user_id}&SeasonId={season1_id}&Fields=Overview,PrimaryImageAspectRatio"
        ),
        &token,
    ))
    .await;
    assert_eq!(season1_page["TotalRecordCount"], 3);
    let season1_ids: Vec<String> = season1_page["Items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["Id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        season1_ids,
        vec![
            ep_s1e1_v1.to_string(),
            ep_s1e2.to_string(),
            ep_s1e3_strm.to_string()
        ]
    );

    let sliced: Value = item_response(app.get_auth(
        &format!(
            "/Shows/{series_id}/Episodes?UserId={user_id}&StartIndex=1&Limit=1&Fields=Overview,PrimaryImageAspectRatio"
        ),
        &token,
    ))
    .await;
    assert_eq!(sliced["TotalRecordCount"], 4);
    assert_eq!(sliced["Items"].as_array().unwrap().len(), 1);
    assert_eq!(sliced["Items"][0]["Id"], ep_s1e2.to_string());

    // 2. Requesting heavy JSONB fields must bypass lite projection and return complete data.
    let rich_page: Value = item_response(app.get_auth(
        &format!(
            "/Shows/{series_id}/Episodes?UserId={user_id}&Fields=People,MediaSources,MediaStreams,Chapters,Bitrate,RealFrameRate"
        ),
        &token,
    ))
    .await;
    assert_eq!(rich_page["TotalRecordCount"], 4);
    let rich_ep2 = &rich_page["Items"][1];
    assert_eq!(rich_ep2["Id"], ep_s1e2.to_string());
    let people = rich_ep2["People"].as_array().unwrap();
    assert_eq!(people.len(), 1);
    assert_eq!(people[0]["Name"], "Lead Actor");
    let sources = rich_ep2["MediaSources"].as_array().unwrap();
    assert_eq!(sources.len(), 1);
    assert_eq!(sources[0]["RunTimeTicks"], 25_000_000_000_i64);
    let streams = rich_ep2["MediaStreams"].as_array().unwrap();
    assert_eq!(streams.len(), 2);
    assert_eq!(streams[0]["Codec"], "h264");
    assert_eq!(streams[1]["Codec"], "aac");
    let chapters = rich_ep2["Chapters"].as_array().unwrap();
    assert_eq!(chapters.len(), 2);
    assert_eq!(chapters[0]["Name"], "Opening");
    assert_eq!(chapters[1]["Name"], "Main");
    assert_eq!(rich_ep2["Bitrate"], 8_500_000);
    assert!(
        rich_ep2["RealFrameRate"]
            .as_f64()
            .is_some_and(|fps| (fps - 23.976).abs() < 0.01)
    );
    for path in ["/Items".to_owned(), format!("/Users/{user_id}/Items")] {
        let page = item_response(app.get_auth(
            &format!("{path}?Recursive=true&IncludeItemTypes=Episode&Ids={ep_s1e2}&Fields=RealFrameRate&EnableImages=false"),
            &token,
        ))
        .await;
        let episode = &page["Items"][0];
        assert_eq!(episode["Id"], ep_s1e2.to_string());
        assert_eq!(
            episode["RealFrameRate"], rich_ep2["RealFrameRate"],
            "{path}"
        );
        for key in ["Bitrate", "MediaStreams", "MediaSources"] {
            assert!(episode.get(key).is_none(), "{key} leaked into {path}");
        }
    }

    // 3. Cross-show SeasonId must attach Show B's artwork (never Show A's preloaded row),
    //    and a hidden-library SeasonId must return 404 (never act as an existence oracle).
    let mut series_b_insert = empty_media_insert(format!("Other Show {name}"), "Series", library);
    series_b_insert.is_folder = true;
    series_b_insert.path = Some(format!("/media/{name}_b"));
    let series_b_id = items::insert(&pool, &series_b_insert).await.unwrap();
    crate::common::set_artwork(&pool, series_b_id, &[("Primary", "show-b-primary-tag")]).await;
    let mut season_b_insert = empty_media_insert("Season 1".into(), "Season", library);
    season_b_insert.is_folder = true;
    season_b_insert.path = Some(format!("/media/{name}_b/Season 1"));
    season_b_insert.parent_id = Some(series_b_id);
    season_b_insert.series_id = Some(series_b_id);
    season_b_insert.index_number = Some(1);
    let season_b_id = items::insert(&pool, &season_b_insert).await.unwrap();
    let mut ep_b_insert = empty_media_insert("Other Show Pilot".into(), "Episode", library);
    ep_b_insert.parent_id = Some(season_b_id);
    ep_b_insert.series_id = Some(series_b_id);
    ep_b_insert.season_id = Some(season_b_id);
    ep_b_insert.parent_index_number = Some(1);
    ep_b_insert.index_number = Some(1);
    ep_b_insert.path = Some(format!("/media/{name}_b/S01E01.mkv"));
    let _ep_b_id = items::insert(&pool, &ep_b_insert).await.unwrap();

    let cross_show_page: Value = item_response(app.get_auth(
        &format!(
            "/Shows/{series_id}/Episodes?UserId={user_id}&SeasonId={season_b_id}&Fields=Overview,PrimaryImageAspectRatio"
        ),
        &token,
    ))
    .await;
    assert_eq!(cross_show_page["TotalRecordCount"], 1);
    assert_eq!(
        cross_show_page["Items"][0]["SeriesName"],
        format!("Other Show {name}")
    );
    assert_eq!(
        cross_show_page["Items"][0]["SeriesPrimaryImageTag"],
        "show-b-primary-tag"
    );

    let hidden_lib = insert_test_library(&pool, &format!("{name}-hidden"), "tvshows").await;
    let mut hidden_series = empty_media_insert(format!("Hidden {name}"), "Series", hidden_lib);
    hidden_series.is_folder = true;
    hidden_series.path = Some(format!("/media/{name}_hidden"));
    let hidden_series_id = items::insert(&pool, &hidden_series).await.unwrap();
    let mut hidden_season = empty_media_insert("Season 1".into(), "Season", hidden_lib);
    hidden_season.is_folder = true;
    hidden_season.path = Some(format!("/media/{name}_hidden/Season 1"));
    hidden_season.parent_id = Some(hidden_series_id);
    hidden_season.series_id = Some(hidden_series_id);
    hidden_season.index_number = Some(1);
    let hidden_season_id = items::insert(&pool, &hidden_season).await.unwrap();

    let restricted_name = format!("{name}-restricted");
    let restricted_policy = json!({
        "IsAdministrator": false,
        "IsDisabled": false,
        "EnableAllFolders": false,
        "EnabledFolders": [library.to_string()],
        "BlockedTags": ["PRIVATE-SEASON"],
        "EnableAllDevices": true
    });
    let restricted_user_id =
        users::insert(&pool, &restricted_name, "", &restricted_policy, &json!({}))
            .await
            .unwrap();
    let restricted_token = app
        .authenticate_token(&restricted_name, &format!("dev-{restricted_name}"))
        .await;
    // A visible episode does not grant access to a blocked season. The
    // visible series remains, without reconstructing the season as a folder.
    let parents =
        item_response(app.get_auth(&format!("/Items/{ep_s1e2}/Ancestors"), &restricted_token))
            .await;
    assert_eq!(parents[0]["Id"], series_id.to_string());
    let private_season = season1_id.to_string();
    assert!(
        !parents
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| { entry["Id"] == private_season || entry["Name"] == "Season 1" })
    );
    for denied in [hidden_season_id, season1_id] {
        for url in [
            format!("/Shows/{series_id}/Episodes?SeasonId={denied}"),
            format!("/Shows/{denied}/Episodes"),
        ] {
            let response = app.get_auth(&url, &restricted_token).send().await.unwrap();
            assert_eq!(response.status(), 404, "{url}");
        }
    }
    for url in [
        format!("/Shows/{series_id}/Episodes?SeasonId={season2_id}"),
        format!("/Shows/{season2_id}/Episodes?Season=1"),
    ] {
        let page = item_response(app.get_auth(&url, &restricted_token)).await;
        assert_eq!(page["TotalRecordCount"], 1);
        assert_eq!(page["Items"][0]["Id"], ep_s2e1.to_string());
    }

    // The wire parser validates the Int32 even when the path already selects a season.
    let bad_season = app
        .get_auth(
            &format!("/Shows/{season2_id}/Episodes?Season=bad"),
            &restricted_token,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(bad_season.status(), 500);
    assert_eq!(
        bad_season.text().await.unwrap(),
        "The input string 'bad' was not in a correct format."
    );
    users::delete(&pool, restricted_user_id).await.unwrap();
    libraries::delete(&pool, hidden_lib).await.unwrap();
    libraries::delete(&pool, library).await.unwrap();
    users::delete(&pool, user_id).await.unwrap();
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn show_episodes_cache_invalidates_on_playstate_and_metadata_updates() {
    use crate::common::{empty_media_insert, insert_test_library, unique_tmdb_id};
    use emby_db::repo::{items, libraries, users};
    use serde_json::{Value, json};
    use std::sync::Arc;

    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let name = format!("ep-cache-{}", uuid::Uuid::new_v4().simple());
    let tmdb = unique_tmdb_id();
    let library = insert_test_library(&pool, &name, "tvshows").await;
    let (user_id, token, _) = app.create_and_login_user(&pool, &name, true).await;

    let mut series_insert = empty_media_insert(format!("Cached Show {name}"), "Series", library);
    series_insert.is_folder = true;
    series_insert.path = Some(format!("/media/{name}"));
    series_insert.provider_ids = json!({ "Tmdb": tmdb.to_string() });
    let series_id = items::insert(&pool, &series_insert).await.unwrap();
    let mut ep1_insert = empty_media_insert("Pilot".into(), "Episode", library);
    ep1_insert.parent_id = Some(series_id);
    ep1_insert.series_id = Some(series_id);
    ep1_insert.parent_index_number = Some(1);
    ep1_insert.index_number = Some(1);
    ep1_insert.path = Some(format!("/media/{name}/S01E01.mkv"));
    ep1_insert.overview = Some("Original overview".into());
    ep1_insert.run_time_ticks = Some(27_000_000_000);
    let ep1_id = items::insert(&pool, &ep1_insert).await.unwrap();

    let mut ep2_insert = empty_media_insert("Second".into(), "Episode", library);
    ep2_insert.parent_id = Some(series_id);
    ep2_insert.series_id = Some(series_id);
    ep2_insert.parent_index_number = Some(1);
    ep2_insert.index_number = Some(2);
    ep2_insert.path = Some(format!("/media/{name}/S01E02.mkv"));
    ep2_insert.overview = Some("Second overview".into());
    ep2_insert.run_time_ticks = Some(27_000_000_000);
    let ep2_id = items::insert(&pool, &ep2_insert).await.unwrap();

    let url = format!(
        "/Shows/{series_id}/Episodes?UserId={user_id}&Fields=Overview,PrimaryImageAspectRatio"
    );
    let initial: Value = item_response(app.get_auth(&url, &token)).await;
    assert_eq!(initial["TotalRecordCount"], 2);
    assert_eq!(initial["Items"][0]["Id"], ep1_id.to_string());
    assert_eq!(initial["Items"][0]["Name"], "Pilot");
    assert_eq!(initial["Items"][0]["Overview"], "Original overview");
    assert_eq!(initial["Items"][0]["UserData"]["Played"], false);
    assert_eq!(initial["Items"][1]["Id"], ep2_id.to_string());
    assert_eq!(initial["Items"][1]["UserData"]["Played"], false);

    let read_series = async || {
        app.state
            .media_cache
            .tv_folders(&pool, &[series_id], true, Default::default())
            .await
            .unwrap()
            .pop()
            .unwrap()
    };
    let cached_series = read_series().await;
    assert_eq!(cached_series.name, series_insert.name);
    assert!(Arc::ptr_eq(&cached_series, &read_series().await));

    // One warm parent and two cold parents, repeated across the page.
    // PostgreSQL counts executions as well as distinct prepared statements.
    let mut parents = vec![series_id];
    for n in 1..=2 {
        let mut row = empty_media_insert(format!("Other {n} {name}"), "Series", library);
        row.is_folder = true;
        row.path = Some(format!("/media/{name}-{n}"));
        row.provider_ids = json!({"Tmdb": unique_tmdb_id().to_string()});
        parents.push(items::insert(&pool, &row).await.unwrap());
    }
    let capture = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_lazy_with(pool.connect_options().as_ref().clone());
    let batch = [parents[1], series_id, parents[2], parents[1], series_id];
    for _ in 0..2 {
        let rows = app
            .state
            .media_cache
            .tv_folders(&capture, &batch, true, Default::default())
            .await
            .unwrap();
        assert_eq!(rows.len(), parents.len());
        assert!(
            parents
                .iter()
                .all(|id| rows.iter().any(|row| row.id == *id))
        );
        assert!(rows.iter().any(|row| Arc::ptr_eq(&cached_series, row)));
        let queries: Vec<(String, i64)> = sqlx::query_as(
            "SELECT statement, custom_plans + generic_plans FROM pg_prepared_statements
             WHERE statement LIKE '%media_versions%' AND statement NOT LIKE '%pg_prepared_statements%'",
        )
        .fetch_all(&capture).await.unwrap();
        assert_eq!(queries.len(), 1, "{queries:?}");
        assert!(queries[0].0.contains("ANY("), "{queries:?}");
        assert_eq!(queries[0].1, 1, "{queries:?}");
    }
    capture.close().await;

    // Mutate ep1's overview directly in PostgreSQL (bypassing API invalidation) to prove
    // that the second request genuinely hits the in-process L1 encoded response cache.
    sqlx::query(
        "UPDATE media_entities SET overview = 'Out-of-band DB change'
         WHERE id = (SELECT entity_id FROM media_versions WHERE id = $1)",
    )
    .bind(ep1_id)
    .execute(&pool)
    .await
    .unwrap();
    let cached_hit: Value = item_response(app.get_auth(&url, &token)).await;
    assert_eq!(
        cached_hit["Items"][0]["Overview"], "Original overview",
        "warm L1 cache must serve the cached response before invalidation"
    );

    // Marking ep1 played must immediately invalidate the local page and flip UserData.Played
    // (as well as revealing the fresh DB overview) on the very next call.
    let played_resp = app
        .post_auth(&format!("/Users/{user_id}/PlayedItems/{ep1_id}"), &token)
        .send()
        .await
        .unwrap();
    assert_eq!(played_resp.status(), 200);

    let after_played: Value = item_response(app.get_auth(&url, &token)).await;
    assert_eq!(after_played["Items"][0]["UserData"]["Played"], true);
    assert_eq!(
        after_played["Items"][0]["Overview"],
        "Out-of-band DB change"
    );
    assert_eq!(after_played["Items"][1]["UserData"]["Played"], false);
    assert!(Arc::ptr_eq(&cached_series, &read_series().await));

    let renamed = format!("Renamed Show {name}");
    let rename_resp = app
        .post_auth(&format!("/Items/{series_id}"), &token)
        .json(&json!({ "Name": renamed }))
        .send()
        .await
        .unwrap();
    assert_eq!(rename_resp.status(), 204);
    let after_rename: Value = item_response(app.get_auth(&url, &token)).await;
    assert_eq!(after_rename["Items"][0]["SeriesName"], renamed);
    let refreshed_series = read_series().await;
    assert!(!Arc::ptr_eq(&cached_series, &refreshed_series));
    assert_eq!(refreshed_series.name, renamed);

    // Updating ep1 metadata must immediately reflect the new name and overview.
    let update_resp = app
        .post_auth(&format!("/Items/{ep1_id}"), &token)
        .json(&json!({
            "Name": "Pilot Revised",
            "Overview": "Updated overview"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(update_resp.status(), 204);

    let after_update: Value = item_response(app.get_auth(&url, &token)).await;
    assert_eq!(after_update["Items"][0]["Name"], "Pilot Revised");
    assert_eq!(after_update["Items"][0]["Overview"], "Updated overview");
    assert_eq!(after_update["Items"][0]["UserData"]["Played"], true);

    libraries::delete(&pool, library).await.unwrap();
    users::delete(&pool, user_id).await.unwrap();
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn seaorm_episode_structure_split_tag_edits_and_metadata_reset_contracts()
-> anyhow::Result<()> {
    use crate::common::{
        empty_media_insert, insert_test_library, insert_test_series_and_episodes, unique_tmdb_id,
    };
    use emby_db::repo::{
        items::{self, EpisodeStructureUpdate, MediaItemFields, MediaItemUpdate},
        libraries,
        search_index::entity_search_and_sort_keys,
    };
    use serde_json::{Value, json};

    let pool = test_pool().await;
    let name = format!("episode-split-{}", uuid::Uuid::new_v4());
    let library = insert_test_library(&pool, &name, "tvshows").await;
    let tmdb = unique_tmdb_id();
    let (series, _) = insert_test_series_and_episodes(&pool, library, &name, tmdb, 0, &[]).await;
    let mut season = empty_media_insert("Season 1".into(), "Season", library);
    season.is_folder = true;
    season.is_synthetic = true;
    season.parent_id = Some(series);
    season.series_id = Some(series);
    let first = items::insert(&pool, &season).await?;
    season.name = "Season 2".into();
    season.index_number = Some(2);
    season.path = None;
    let second = items::insert(&pool, &season).await?;

    let mut episode = empty_media_insert("Pilot".into(), "Episode", library);
    episode.parent_id = Some(first);
    episode.series_id = Some(series);
    episode.season_id = Some(first);
    episode.index_number = Some(1);
    episode.original_title = Some("Old title".into());
    episode.extra_data = json!({"ParsedName": "Old file"});
    episode.source_group = Some(format!("/media/{name}"));
    episode.path = Some(format!("/media/{name}/1080p.mkv"));
    let sibling = items::insert(&pool, &episode).await?;
    episode.path = Some(format!("/media/{name}/4k.mkv"));
    episode.media_streams = json!([{"Type": "Video", "Index": 0}]);
    episode.media_sources = json!([{"Id": "main"}, {"Id": "alternate"}]);
    let edited = items::insert(&pool, &episode).await?;

    // An import can learn the season number after both files have landed.
    let edited_path = episode.path.clone().unwrap();
    let (physical, observed_import) =
        items::migration_targets_by_paths(&pool, library, std::slice::from_ref(&edited_path))
            .await?
            .pop()
            .unwrap();
    let imported = MediaItemUpdate {
        parent_index_number: Some(1),
        ..Default::default()
    }
    .apply_imported_checked(
        &pool,
        items::MigrationMetadata {
            observed: &observed_import,
            physical: Some(&physical),
            number: Some(items::SeasonNumber {
                series_id: series,
                season_id: first,
                number: 1,
            }),
            credits: &[],
            media: None,
            chapters: None,
        },
    )
    .await?;
    assert_eq!(imported.write.numbered_season.map(|s| s.number), Some(1));
    let (physical_after, observed_after) =
        items::migration_targets_by_paths(&pool, library, std::slice::from_ref(&edited_path))
            .await?
            .pop()
            .unwrap();
    assert!(matches!(
        MediaItemUpdate {
            parent_index_number: Some(9),
            ..Default::default()
        }
        .apply_imported_checked(
            &pool,
            items::MigrationMetadata {
                observed: &observed_after,
                physical: Some(&physical_after),
                number: Some(items::SeasonNumber {
                    series_id: series,
                    season_id: first,
                    number: 9,
                }),
                credits: &[],
                media: None,
                chapters: None,
            },
        )
        .await,
        Err(emby_db::DbError::Conflict(_))
    ));
    assert_eq!(
        items::get_by_id(&pool, first).await?.unwrap().index_number,
        Some(1)
    );
    let before = items::get_by_id(&pool, edited).await?.unwrap();
    assert_eq!(before.parent_index_number, Some(1));
    let original_key =
        crate::common::content_for_alias(&pool, &format!("episode:tmdb:{tmdb}:s1:e1")).await;
    let content_ids =
        async |ids: &[i64]| -> emby_db::DbResult<std::collections::HashMap<i64, i64>> {
            Ok(
                items::get_by_ids_projected(&pool, ids, MediaItemFields::BASIC)
                    .await?
                    .into_iter()
                    .map(|row| (row.id, row.content_id))
                    .collect(),
            )
        };
    let keys = content_ids(&[first, sibling, edited]).await?;
    assert_eq!(
        keys[&first],
        crate::common::content_for_alias(&pool, &format!("season:tmdb:{tmdb}:s1")).await
    );
    assert_eq!(keys[&sibling], original_key);
    assert_eq!(keys[&edited], original_key);

    let labels = json!({"SeriesName": "三体", "SeasonName": "Season 2", "Ignored": 1});
    let move_episode = async |patch: &Value| -> emby_db::DbResult<EpisodeStructureUpdate> {
        let mut current =
            items::get_scanner_items_by_paths(&pool, library, std::slice::from_ref(&edited_path))
                .await?
                .pop()
                .unwrap();
        Ok(current
            .apply_scan(
                &pool,
                items::ScanUpdate {
                    episode: Some(items::ScannedEpisode {
                        series_id: series,
                        season_id: second,
                        index_number: Some(3),
                        index_number_end: None,
                        parent_index_number: Some(2),
                        managed_extra_patch: patch.clone(),
                    }),
                    ..Default::default()
                },
            )
            .await?
            .unwrap()
            .episode)
    };
    let mut observation =
        items::get_scanner_items_by_paths(&pool, library, &[episode.path.clone().unwrap()])
            .await?
            .pop()
            .unwrap();
    let move_one_file = || items::ScanUpdate {
        episode: Some(items::ScannedEpisode {
            series_id: series,
            season_id: second,
            index_number: Some(3),
            index_number_end: None,
            parent_index_number: Some(2),
            managed_extra_patch: json!({"SeriesName": "三体"}),
        }),
        ..Default::default()
    };
    let split = observation
        .apply_scan(&pool, move_one_file())
        .await?
        .unwrap();
    assert!(split.changed);
    assert_eq!(split.episode, EpisodeStructureUpdate::IdentityReset);
    // The very same snapshot must not be allowed to detach the new owner.
    assert!(
        observation
            .apply_scan(&pool, move_one_file())
            .await?
            .is_none()
    );
    assert_eq!(
        move_episode(&labels).await?,
        EpisodeStructureUpdate::LabelsOnly
    );
    assert_eq!(
        move_episode(&labels).await?,
        EpisodeStructureUpdate::Unchanged
    );
    let moved = items::get_by_id(&pool, edited).await?.unwrap();
    let unchanged = items::get_by_id(&pool, sibling).await?.unwrap();
    assert_ne!(moved.entity_id, before.entity_id);
    assert_ne!(moved.presentation_id, before.presentation_id);
    assert_eq!(moved.parent_id, Some(second));
    assert_eq!(moved.season_id, Some(second));
    assert_eq!(moved.parent_index_number, Some(2));
    assert_eq!(moved.index_number, Some(3));
    assert_eq!(moved.original_title, None);
    assert_eq!(
        moved.extra_data,
        json!({"SeriesName": "三体", "SeasonName": "Season 2"})
    );
    assert_eq!(unchanged.entity_id, before.entity_id);
    assert_eq!(unchanged.presentation_id, before.presentation_id);
    assert_eq!(unchanged.season_id, Some(first));
    assert_eq!(unchanged.index_number, Some(1));
    assert_eq!(unchanged.original_title, before.original_title);
    let keys = content_ids(&[sibling, edited]).await?;
    assert_eq!(keys[&sibling], original_key);
    assert_eq!(
        keys[&edited],
        crate::common::content_for_alias(&pool, &format!("episode:tmdb:{tmdb}:s2:e3")).await
    );

    let entity = moved.entity_id;
    let search_keys = || {
        sqlx::query_as::<_, (String, String)>(
            "SELECT search_text, pinyin_sort_name FROM media_entities WHERE id = $1",
        )
        .bind(entity)
        .fetch_one(&pool)
    };
    assert_eq!(
        search_keys().await?,
        entity_search_and_sort_keys("Pilot", None, Some("pilot"), &moved.extra_data)
    );
    let mut scanned =
        items::get_scanner_items_by_paths(&pool, library, &[episode.path.clone().unwrap()])
            .await?
            .pop()
            .unwrap();
    assert!(
        scanned
            .apply_scan(
                &pool,
                items::ScanUpdate {
                    display_name: Some("黎明 HD".into()),
                    ..Default::default()
                }
            )
            .await?
            .unwrap()
            .changed
    );
    let metadata = MediaItemUpdate {
        overview: Some("Scraped overview".into()),
        provider_ids: Some(json!({"Tmdb": unique_tmdb_id().to_string()})),
        tags: Some(json!(["Drama"])),
        is_locked: Some(true),
        locked_fields: Some(json!(["Overview"])),
        ..Default::default()
    };
    items::update_metadata(&pool, edited, &metadata).await?;
    let tags = || {
        sqlx::query_as::<_, (Value, Value)>(
            "SELECT tags, linlang_normalized_text_array(tags) AS normalized_tags
             FROM media_entities WHERE id = $1",
        )
        .bind(entity)
        .fetch_one(&pool)
    };
    assert!(
        items::update_item_tags(
            &pool,
            edited,
            items::TagAction::Add,
            &[
                " drama ".into(),
                " SciFi ".into(),
                "SCIFI".into(),
                " ".into(),
            ],
        )
        .await?
    );
    assert_eq!(
        tags().await?,
        (json!(["Drama", "SciFi"]), json!(["drama", "scifi"]))
    );
    assert!(
        items::update_item_tags(&pool, edited, items::TagAction::Delete, &[" DRAMA ".into()])
            .await?
    );
    assert_eq!(tags().await?, (json!(["SciFi"]), json!(["scifi"])));

    assert!(items::set_item_public(&pool, edited, true).await?);
    assert!(!items::set_item_public(&pool, edited, true).await?);
    assert!(
        !scanned
            .apply_scan(
                &pool,
                items::ScanUpdate {
                    display_name: Some("Blocked edit".into()),
                    ..Default::default()
                }
            )
            .await?
            .unwrap()
            .changed
    );
    assert_eq!(scanned.name, "黎明 HD");
    assert_eq!(
        search_keys().await?,
        entity_search_and_sort_keys("黎明 HD", None, Some("黎明 hd"), &moved.extra_data)
    );
    let count = items::edit_media_streams(&pool, &moved, |streams| -> emby_db::DbResult<_> {
        streams.push(json!({"Type": "Subtitle", "IsExternal": true, "Index": 1}));
        Ok(streams.len())
    })
    .await?;
    assert_eq!(count, 2);
    let updated = items::get_by_id(&pool, edited).await?.unwrap();
    assert_eq!(updated.extra_data["IsPublic"], true);
    assert_eq!(updated.extra_data["SeriesName"], "三体");
    assert_eq!(updated.overview.as_deref(), Some("Scraped overview"));
    assert!(updated.is_locked);
    let sources = updated.media_sources.as_array().unwrap();
    assert_eq!(sources.len(), 2);
    assert_eq!(updated.media_streams[1]["IsExternal"], true);
    for source in sources {
        assert_eq!(source["MediaStreams"], updated.media_streams);
    }
    assert!(items::remove_alternate_media_sources(&pool, edited).await?);
    assert!(!items::remove_alternate_media_sources(&pool, edited).await?);

    let has_binding = || {
        sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM media_entity_provider_ids WHERE entity_id = $1)",
        )
        .bind(entity)
        .fetch_one(&pool)
    };
    assert!(has_binding().await?);
    items::reset_metadata_fields_for_versions(&pool, &[edited]).await?;
    assert!(!has_binding().await?);
    let reset = items::get_by_id(&pool, edited).await?.unwrap();
    assert_eq!(reset.overview, None);
    assert_eq!(reset.provider_ids, json!({}));
    assert_eq!(reset.locked_fields, json!([]));
    assert!(!reset.is_locked);
    assert_eq!(tags().await?, (json!([]), json!([])));
    assert_eq!(reset.name, "黎明 HD");
    assert_eq!(reset.media_sources, json!([sources[0]]));
    assert_eq!(reset.media_streams, updated.media_streams);

    // Clearing the series identity also invalidates keys of unedited descendants.
    items::reset_metadata_fields_for_versions(&pool, &[series]).await?;
    let keys = content_ids(&[sibling, edited]).await?;
    assert_ne!(keys[&sibling], original_key);
    assert_ne!(keys[&sibling], keys[&edited]);
    for id in keys.values() {
        assert!(
            !sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS(SELECT FROM content_keys WHERE content_id = $1)"
            )
            .bind(id)
            .fetch_one(&pool)
            .await?
        );
    }

    libraries::delete(&pool, library).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn playlist_edits_advance_the_detail_and_sort_revision() {
    use crate::common::{insert_test_library, insert_test_series_and_episodes, unique_tmdb_id};
    use emby_db::repo::{libraries, playlists, users};
    use serde_json::json;

    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let name = format!("playlist-{}", uuid::Uuid::new_v4());
    let library = insert_test_library(&pool, &name, "tvshows").await;
    let (_, episodes) = insert_test_series_and_episodes(
        &pool,
        library,
        &name,
        unique_tmdb_id(),
        0,
        &[(1, 1, "One"), (1, 2, "Two")],
    )
    .await;
    let (user, token, _) = app.create_and_login_user(&pool, &name, true).await;
    let (id, _) = playlists::insert_with_items(&pool, "Old", user, Some("Video"), &[episodes[0]])
        .await
        .unwrap();
    let other = playlists::insert(&pool, "Z last", user, Some("Video"))
        .await
        .unwrap();
    let detail = format!("/Users/{user}/Items/{id}");
    let playlist = format!("/Playlists/{id}/Items");
    let read = async || item_response(app.get_auth(&detail, &token)).await;
    let before = read().await;
    assert_eq!(before["ChildCount"], 1);
    let rename = |title: &str| {
        app.post_auth(&format!("/Items/{id}"), &token)
            .json(&json!({"Name":title}))
    };
    assert_eq!(rename("   ").send().await.unwrap().status(), 400);
    assert_eq!(rename("After").send().await.unwrap().status(), 204);
    let mut previous = read().await;
    assert_eq!(previous["Name"], "After");
    assert_ne!(previous["Etag"], before["Etag"]);
    assert_eq!(previous["DateCreated"], before["DateCreated"]);
    assert_eq!(rename("After").send().await.unwrap().status(), 204);
    assert_eq!(read().await["Etag"], previous["Etag"]);
    let url = format!(
        "/Users/{user}/Items?Recursive=true&IncludeItemTypes=Playlist&Ids={id},{other}&SortBy=DateModified&SortOrder=Descending&Limit=1"
    );
    let page = item_response(app.get_auth(&url, &token)).await;
    assert_eq!(page["Items"][0]["Name"], "After");
    let members = item_response(app.get_auth(&playlist, &token)).await;
    let first = members["Items"][0]["PlaylistItemId"].as_str().unwrap();
    let added =
        item_response(app.post_auth(&format!("{playlist}?Ids={}", episodes[1]), &token)).await;
    assert_eq!(added["ItemAddedCount"], 1);
    let appended = read().await;
    assert_eq!(appended["ChildCount"], 2);
    emby_db::repo::playstate::set_favorite(&pool, user, episodes[1], true)
        .await
        .unwrap();
    let url = format!("{playlist}?UserId={user}");
    let entries = item_response(app.get_auth(&url, &token)).await;
    assert_eq!(entries["Items"][0]["UserData"]["IsFavorite"], false);
    assert_eq!(entries["Items"][1]["UserData"]["IsFavorite"], true);
    let lean = item_response(app.get_auth(&format!("{url}&EnableUserData=false"), &token)).await;
    assert!(lean["Items"][1].get("UserData").is_none());
    assert_ne!(appended["Etag"], previous["Etag"]);
    assert_ne!(appended["DateModified"], previous["DateModified"]);
    previous = appended;
    for (path, changed, count) in [
        (format!("{playlist}/{first}/Move/1"), true, 2),
        (format!("{playlist}/{first}/Move/1"), false, 2),
        (format!("{playlist}/Delete?EntryIds={first}"), true, 1),
        (format!("{playlist}/Delete?EntryIds={first}"), false, 1),
    ] {
        assert_eq!(
            app.post_auth(&path, &token).send().await.unwrap().status(),
            204
        );
        let next = read().await;
        assert_eq!(next["ChildCount"], count);
        assert_eq!(next["Etag"] != previous["Etag"], changed, "{path}");
        assert_eq!(
            next["DateModified"] != previous["DateModified"],
            changed,
            "{path}"
        );
        previous = next;
    }
    users::delete(&pool, user).await.unwrap();
    libraries::delete(&pool, library).await.unwrap();
}
