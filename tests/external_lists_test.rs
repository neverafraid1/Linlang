//! PostgreSQL 19 integration tests for external lists (MDBList & TMDB List),
//! full-chart virtual item rendering (`LocationType: "Virtual"`), smart
//! collection BoxSet sync, poster image proxy, ACL isolation, and admin CRUD.

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

use axum::{
    Json, Router,
    extract::Path as AxumPath,
    http::{StatusCode, Uri, header},
    response::IntoResponse,
    routing::get,
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::common::{
    TestApp, emby_auth_header, empty_media_insert, insert_test_library,
    insert_test_series_and_episodes, test_pool, unique_tmdb_id,
};

const TINY_PNG_B64: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC";

fn tiny_png_bytes() -> Vec<u8> {
    STANDARD.decode(TINY_PNG_B64).expect("valid base64 1x1 PNG")
}

fn put_auth(app: &TestApp, path: &str, token: &str) -> reqwest::RequestBuilder {
    app.client
        .put(format!("{}{}", app.base_url, path))
        .header("X-Emby-Authorization", emby_auth_header(token))
}

async fn create_restricted_user(
    app: &TestApp,
    pool: &sqlx::PgPool,
    name: &str,
    enabled_folder_ids: &[i64],
) -> (Uuid, String) {
    let enabled_folders: Vec<String> = enabled_folder_ids.iter().map(ToString::to_string).collect();
    let policy = json!({
        "IsAdministrator": false,
        "IsDisabled": false,
        "EnableAllFolders": false,
        "EnabledFolders": enabled_folders,
        "EnableAllDevices": true,
    });
    let uid = emby_db::repo::users::insert(pool, name, "", &policy, &json!({}))
        .await
        .expect("insert restricted user");
    let token = app.authenticate_token(name, &format!("dev-{name}")).await;
    (uid, token)
}

async fn spawn_mock_router(router: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock external list server");
    let addr = listener.local_addr().expect("mock local addr");
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (format!("http://{addr}"), handle)
}

async fn insert_movie_with_tmdb(
    pool: &sqlx::PgPool,
    library_id: i64,
    name: &str,
    tmdb_id: &str,
    imdb_id: Option<&str>,
    year: i32,
    suffix: &str,
) -> i64 {
    let mut movie = empty_media_insert(name.to_owned(), "Movie", library_id);
    movie.path = Some(format!("/media/extlist_{suffix}/{tmdb_id}.mkv"));
    movie.production_year = Some(year);
    movie.community_rating = Some(8.5);
    movie.run_time_ticks = Some(120 * 600_000_000);
    let mut providers = serde_json::Map::new();
    providers.insert("Tmdb".into(), json!(tmdb_id));
    if let Some(imdb) = imdb_id {
        providers.insert("Imdb".into(), json!(imdb));
    }
    movie.provider_ids = Value::Object(providers);
    emby_db::repo::items::insert(pool, &movie)
        .await
        .expect("insert test movie")
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn external_list_snapshot_rejects_damage_and_preserves_unchanged_rows() {
    use emby_db::repo::{collections, external_lists, libraries, users};
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let name = format!("snapshot-{}", Uuid::new_v4());
    let (admin, token, _) = app.create_and_login_user(&pool, &name, true).await;
    let library = insert_test_library(&pool, &name, "movies").await;
    let tmdb = unique_tmdb_id();
    let movie =
        insert_movie_with_tmdb(&pool, library, &name, &tmdb.to_string(), None, 2020, &name).await;
    let target = collections::insert_with_items(&pool, &name, None, &[movie], false)
        .await
        .unwrap();
    let payload = Arc::new(Mutex::new(json!({"error":"List not found","items":[]})));
    let response = payload.clone();
    let (cancel, cancellation) = tokio::sync::watch::channel(false);
    let router = Router::new().route(
        "/lists/mock/snapshot/json",
        get(move || {
            let body = response.lock().unwrap().clone();
            if body["error"] == "cancel" {
                cancel.send(true).unwrap();
            }
            async move { Json(body) }
        }),
    );
    let (origin, handle) = spawn_mock_router(router).await;
    app.state.runtime_config.write().await.http_proxy = Some(origin);
    let created: Value = app
        .post_auth("/Linlang/ExternalLists", &token)
        .json(&json!({
            "Name": name, "Provider": "mdblist", "CollectionType": "movies",
            "SourceUrl": "http://mdblist.example.test/lists/mock/snapshot/json",
            "SourceLibraryIds": [library.to_string()], "AutoRefreshHours": 24,
            "OutputMode": "collection", "AdoptCollectionId": target.to_string(),
            "ShowMissingItems": false, "SyncNow": false
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let id: i64 = created["Id"].as_str().unwrap().parse().unwrap();
    let url = format!("/Linlang/ExternalLists/{id}");
    let sync = async || {
        app.post_auth(&format!("{url}/Sync"), &token)
            .send()
            .await
            .unwrap()
            .status()
    };
    let list = async || external_lists::get_by_id(&pool, id).await.unwrap().unwrap();
    let members = async || {
        emby_db::repo::items::query_ordered_version_ids(
            &pool,
            &emby_db::repo::items::ItemQuery {
                collection_id: Some(target),
                ..Default::default()
            },
        )
        .await
        .unwrap()
    };
    // PostgreSQL xmin changes on any UPDATE or delete + reinsert, even with the same ID.
    let snapshot =
        async || {
            sqlx::query_as::<_,(i64, String)>(
        "SELECT id, xmin::text FROM external_list_items WHERE list_id = $1 ORDER BY position"
    ).bind(id).fetch_all(&pool).await.unwrap()
        };
    assert_eq!(sync().await, StatusCode::BAD_GATEWAY);
    assert_eq!(members().await, [movie]);
    assert!(list().await.last_synced_at.is_none());
    let revision = async || {
        sqlx::query_scalar::<_, String>("SELECT xmin::text FROM external_lists WHERE id = $1")
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap()
    };
    let first_failure = revision().await;
    assert_eq!(sync().await, StatusCode::BAD_GATEWAY);
    assert_eq!(revision().await, first_failure);
    *payload.lock().unwrap() = json!({"error":"source unavailable"});
    assert_eq!(sync().await, StatusCode::BAD_GATEWAY);
    assert_ne!(revision().await, first_failure);
    assert!(
        list()
            .await
            .last_error
            .unwrap()
            .contains("source unavailable")
    );

    // Hold the due batch at the dispatch boundary while an administrator
    // disables the list. A manual refresh must still be possible.
    let at = chrono::Utc::now();
    assert!(
        external_lists::due_ids(&pool, at)
            .await
            .unwrap()
            .contains(&id)
    );
    let state = app.state.library_admin();
    // The HTTP handler signals cancellation before returning a different error.
    // A stopped run must not report or publish that response as a failed sync.
    let prior = list().await;
    *payload.lock().unwrap() = json!({"error":"cancel"});
    let stopped = emby_app::external_lists::execute(
        &state,
        emby_app::external_lists::ListAction::SyncDue {
            id,
            at,
            cancel: Some(&cancellation),
        },
    )
    .await
    .unwrap();
    assert!(*cancellation.borrow());
    assert!(stopped.is_none());
    assert_eq!(list().await, prior);
    assert_eq!(members().await, [movie]);
    let scheduled = async || {
        emby_app::external_lists::execute(
            &state,
            emby_app::external_lists::ListAction::SyncDue {
                id,
                at,
                cancel: None,
            },
        )
        .await
        .unwrap()
    };
    let enabled = async |value: bool| {
        put_auth(&app, &url, &token)
            .json(&json!({
                "Name": name, "Provider": "mdblist", "CollectionType": "movies",
                "SourceUrl": "http://mdblist.example.test/lists/mock/snapshot/json",
                "SourceLibraryIds": [library.to_string()], "AutoRefreshHours": 24,
                "ShowMissingItems": false, "Enabled": value
            }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
    };
    enabled(false).await;
    assert!(scheduled().await.is_none());
    let first = json!({"title":"Movie","id":tmdb});
    let middle = json!({"title":"No provider id"});
    let last = json!({"title":"Third","id":unique_tmdb_id()});
    *payload.lock().unwrap() = json!([first, middle, last]);
    assert_eq!(sync().await, StatusCode::OK);
    let before = snapshot().await;
    assert_eq!(before.len(), 3);
    enabled(true).await;
    // The manual sync has now satisfied the previously captured due batch.
    assert!(scheduled().await.is_none());
    assert_eq!(sync().await, StatusCode::OK);
    assert_eq!(snapshot().await, before);
    let good_sync = list().await.last_synced_at;
    assert!(good_sync.is_some());
    for bad in [
        json!([null]),
        json!([last, {}]),
        json!({"error":"bad","results":[]}),
    ] {
        *payload.lock().unwrap() = bad;
        assert_eq!(sync().await, StatusCode::BAD_GATEWAY);
        let failed = list().await;
        assert_eq!(failed.last_sync_status, "error");
        assert_eq!(failed.last_synced_at, good_sync);
        assert_eq!(snapshot().await, before);
        assert_eq!(members().await, [movie]);
    }
    *payload.lock().unwrap() = json!([last, middle, first]);
    assert_eq!(sync().await, StatusCode::OK);
    let swapped = snapshot().await;
    assert_eq!(swapped[0].0, before[2].0);
    assert_eq!(swapped[1], before[1]);
    assert_eq!(swapped[2].0, before[0].0);
    *payload.lock().unwrap() = json!([last,middle,first,{"title":"Fourth"}]);
    assert_eq!(sync().await, StatusCode::OK);
    let extended = snapshot().await;
    assert_eq!(extended.len(), 4);
    assert_eq!(extended[..3], swapped);
    *payload.lock().unwrap() = json!([]);
    assert_eq!(sync().await, StatusCode::OK);
    assert!(snapshot().await.is_empty());
    assert!(members().await.is_empty());
    assert_eq!(list().await.last_sync_status, "ok");
    app.delete_auth(&format!("{url}?DeleteTarget=true"), &token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    libraries::delete(&pool, library).await.unwrap();
    users::delete(&pool, admin).await.unwrap();
    handle.abort();
}

/// Test 1: MDBList virtual library full-chart display (`LocationType: "Virtual"`),
/// exact chart rank order mixing owned & unowned titles, virtual item detail,
/// proxied poster image serving, and toggling `ShowMissingItems = false`.
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn external_list_mdblist_virtual_library_full_chart_and_missing_items() {
    let app = TestApp::spawn().await;
    app.state.runtime_config.write().await.tmdb_api_key = None;
    let pool = test_pool().await;
    let suffix = &Uuid::new_v4().simple().to_string()[..8];

    let (admin_id, admin_token, _) = app
        .create_and_login_user(&pool, &format!("el_vlib_admin_{suffix}"), true)
        .await;
    let lib_a = insert_test_library(&pool, &format!("ElLibA_{suffix}"), "movies").await;
    let inception_id = insert_movie_with_tmdb(
        &pool,
        lib_a,
        "Inception",
        "27205",
        Some("tt1375666"),
        2010,
        suffix,
    )
    .await;

    let png_bytes = tiny_png_bytes();
    let mock_router = Router::new()
        .route(
            "/lists/mock/top3/json",
            get(|| async {
                Json(json!([
                    {
                        "id": 155,
                        "tmdb_id": 155,
                        "rank": 1,
                        "title": "The Dark Knight",
                        "original_title": "The Dark Knight",
                        "imdb_id": "tt0468569",
                        "mediatype": "movie",
                        "release_year": 2008,
                        "overview": "Batman raises the stakes in his war on crime.",
                        "rating": 9.0,
                        "poster": "http://posters.example.com/posters/tdk.png",
                        "poster_url": "http://posters.example.com/posters/tdk.png",
                        "genres": ["Action", "Crime", "Drama"]
                    },
                    {
                        "id": 27205,
                        "tmdb_id": 27205,
                        "rank": 2,
                        "title": "Inception",
                        "original_title": "Inception",
                        "imdb_id": "tt1375666",
                        "mediatype": "movie",
                        "release_year": 2010,
                        "overview": "A thief steals corporate secrets through dream-sharing.",
                        "rating": 8.8,
                        "poster": "http://posters.example.com/posters/inception.png",
                        "poster_url": "http://posters.example.com/posters/inception.png",
                        "genres": ["Sci-Fi", "Action"]
                    },
                    {
                        "id": 680,
                        "tmdb_id": 680,
                        "rank": 3,
                        "title": "Pulp Fiction",
                        "original_title": "Pulp Fiction",
                        "imdb_id": "tt0110912",
                        "mediatype": "movie",
                        "release_year": 1994,
                        "overview": "Intertwining tales of crime in Los Angeles.",
                        "rating": 8.9,
                        "poster": "http://posters.example.com/posters/pulp.png",
                        "poster_url": "http://posters.example.com/posters/pulp.png",
                        "genres": ["Crime", "Drama"]
                    }
                ]))
            }),
        )
        .route(
            "/posters/{name}",
            get(move |AxumPath(_name): AxumPath<String>| {
                let bytes = png_bytes.clone();
                async move {
                    (StatusCode::OK, [(header::CONTENT_TYPE, "image/png")], bytes).into_response()
                }
            }),
        );
    let (mock_origin, mock_handle) = spawn_mock_router(mock_router).await;
    let mdblist_url = "http://mdblist.example.test/lists/mock/top3/json";
    app.state.runtime_config.write().await.http_proxy = Some(mock_origin.clone());

    // 1. Create MDBList external list backed by a virtual library with ShowMissingItems = true
    let list_name = format!("ChartTop3_{suffix}");
    let create_resp = app
        .post_auth("/Linlang/ExternalLists", &admin_token)
        .json(&json!({
            "Name": list_name,
            "Provider": "mdblist",
            "SourceUrl": mdblist_url,
            "OutputMode": "virtual_library",
            "ShowMissingItems": true,
            "CollectionType": "movies",
            "SourceLibraryIds": [lib_a.to_string()],
            "SyncNow": false
        }))
        .send()
        .await
        .expect("POST /Linlang/ExternalLists failed");
    let create_status = create_resp.status();
    let created: Value = create_resp.json().await.expect("create response JSON");
    assert_eq!(create_status, 200, "create failed: {created}");
    let list_id = created["Id"].as_str().expect("list Id").to_owned();
    let target_library_id = created["TargetLibraryId"]
        .as_str()
        .expect("TargetLibraryId")
        .to_owned();
    assert!(created["TargetCollectionId"].is_null());

    // 2. Sync external list
    let sync_resp = app
        .post_auth(
            &format!("/Linlang/ExternalLists/{list_id}/Sync"),
            &admin_token,
        )
        .send()
        .await
        .expect("POST /Sync failed");
    let sync_status = sync_resp.status();
    let sync_body: Value = sync_resp.json().await.expect("sync response JSON");
    assert_eq!(sync_status, 200, "sync failed: {sync_body}");
    assert_eq!(sync_body["TotalEntries"], 3);
    assert_eq!(sync_body["MatchedEntries"], 1);
    assert_eq!(sync_body["List"]["TotalEntries"], 3);
    assert_eq!(sync_body["List"]["MatchedEntries"], 1);

    // 3. Query virtual library items -> 3 items in exact chart rank order
    let items_resp = app
        .get_auth(
            &format!("/Users/{admin_id}/Items?ParentId={target_library_id}&Recursive=true"),
            &admin_token,
        )
        .send()
        .await
        .expect("GET virtual library items failed");
    assert_eq!(items_resp.status(), 200);
    let items_body: Value = items_resp.json().await.unwrap();
    assert_eq!(items_body["TotalRecordCount"], 3);
    let items = items_body["Items"].as_array().expect("Items array");
    assert_eq!(items.len(), 3);

    // Index 0: The Dark Knight (unowned -> LocationType: "Virtual")
    assert_eq!(items[0]["Name"], "The Dark Knight");
    assert_eq!(items[0]["LocationType"], "Virtual");
    assert_eq!(items[0]["MediaSources"], json!([]));
    assert_eq!(items[0]["ProviderIds"]["Tmdb"], "155");
    assert!(
        items[0]["ImageTags"]["Primary"]
            .as_str()
            .is_some_and(|tag| !tag.is_empty()),
        "virtual item should expose ImageTags.Primary: {}",
        items[0]
    );
    let virtual_tdk_id = items[0]["Id"].as_str().expect("virtual TDK id").to_owned();

    // Index 1: Inception (owned local playable Movie)
    assert_eq!(items[1]["Id"], inception_id.to_string());
    assert_eq!(items[1]["Name"], "Inception");
    assert_ne!(
        items[1].get("LocationType").and_then(Value::as_str),
        Some("Virtual")
    );

    // Index 2: Pulp Fiction (unowned -> LocationType: "Virtual")
    assert_eq!(items[2]["Name"], "Pulp Fiction");
    assert_eq!(items[2]["LocationType"], "Virtual");
    assert_eq!(items[2]["ProviderIds"]["Tmdb"], "680");

    // ChildCount on virtual library detail matches full chart count
    let lib_detail: Value = app
        .get_auth(
            &format!("/Users/{admin_id}/Items/{target_library_id}"),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(lib_detail["ChildCount"], 3);

    // Latest endpoint also returns all 3 chart items
    let latest: Value = app
        .get_auth(
            &format!("/Users/{admin_id}/Items/Latest?ParentId={target_library_id}"),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(latest.as_array().expect("Latest array").len(), 3);

    // 4. Virtual item detail endpoint
    let detail_resp = app
        .get_auth(
            &format!("/Users/{admin_id}/Items/{virtual_tdk_id}"),
            &admin_token,
        )
        .send()
        .await
        .expect("GET virtual item detail failed");
    assert_eq!(detail_resp.status(), 200);
    let detail: Value = detail_resp.json().await.unwrap();
    assert_eq!(detail["Id"], virtual_tdk_id);
    assert_eq!(detail["Name"], "The Dark Knight");
    assert_eq!(detail["LocationType"], "Virtual");
    assert_eq!(detail["MediaSources"], json!([]));
    assert_eq!(detail["ProviderIds"]["Tmdb"], "155");
    assert!(
        detail["Overview"]
            .as_str()
            .is_some_and(|ov| ov.contains("Batman")),
        "detail should include Overview: {detail}"
    );
    assert!(
        detail["ImageTags"]["Primary"]
            .as_str()
            .is_some_and(|tag| !tag.is_empty())
    );

    // 5. Proxied poster image serving for virtual item
    let img_resp = app
        .get_auth(
            &format!("/Items/{virtual_tdk_id}/Images/Primary"),
            &admin_token,
        )
        .send()
        .await
        .expect("GET virtual item primary image failed");
    assert_eq!(img_resp.status(), 200);
    assert_eq!(
        img_resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("image/png")
    );
    assert_eq!(
        img_resp.headers()[header::CACHE_CONTROL],
        "private, max-age=0, must-revalidate"
    );
    assert!(
        img_resp.headers()[header::ETAG]
            .to_str()
            .unwrap()
            .starts_with('"')
    );
    let fetched_bytes = img_resp.bytes().await.unwrap();
    assert_eq!(fetched_bytes.as_ref(), tiny_png_bytes().as_slice());
    app.state.runtime_config.write().await.http_proxy = None;

    // 6. Toggle ShowMissingItems = false -> only owned Inception remains
    let revisions = async || {
        sqlx::query_as::<_, (String, String)>(
            "SELECT e.xmin::text, l.xmin::text FROM external_lists e
             JOIN libraries l ON l.id = e.target_library_id WHERE e.id = $1",
        )
        .bind(list_id.parse::<i64>().unwrap())
        .fetch_one(&pool)
        .await
        .unwrap()
    };
    let lib_b = insert_test_library(&pool, &format!("ElReplay_{suffix}"), "movies").await;
    let save = async |pins: Vec<String>| {
        let response = put_auth(
            &app,
            &format!("/Linlang/ExternalLists/{list_id}"),
            &admin_token,
        )
        .json(&json!({
            "Name": list_name,
            "Provider": "mdblist",
            "SourceUrl": mdblist_url,
            "ShowMissingItems": false,
            "CollectionType": "movies",
            "SourceLibraryIds": [lib_b.to_string(), lib_a.to_string(), lib_b.to_string()], "PinnedItemIds": pins
        }))
        .send()
        .await
        .unwrap();
        response.status()
    };
    let original = revisions().await;
    assert_eq!(save(vec![]).await, 200);
    let changed = revisions().await;
    assert_ne!(original.0, changed.0);
    assert_eq!(original.1, changed.1);
    let epoch = app.state.media_cache.media_read_cache_epoch();
    assert_eq!(save(vec![]).await, 200);
    assert_eq!(revisions().await, changed);
    assert_eq!(app.state.media_cache.media_read_cache_epoch(), epoch);

    let too_many = (1..=101).map(|id| id.to_string()).collect();
    assert_eq!(save(too_many).await, 400);
    assert_eq!(revisions().await, changed);

    let owned_only: Value = app
        .get_auth(
            &format!("/Users/{admin_id}/Items?ParentId={target_library_id}&Recursive=true"),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(owned_only["TotalRecordCount"], 1);
    let owned_items = owned_only["Items"].as_array().unwrap();
    assert_eq!(owned_items.len(), 1);
    assert_eq!(owned_items[0]["Id"], inception_id.to_string());

    // Changing the depth without re-fetching must not promote rank 2
    // over a missing rank 1. Pins consume the same visible result budget.
    for (show_missing, pins, expected) in [
        (false, vec![], None),
        (true, vec![], Some("The Dark Knight")),
        (false, vec![inception_id.to_string()], Some("Inception")),
    ] {
        let updated: Value = put_auth(
            &app,
            &format!("/Linlang/ExternalLists/{list_id}"),
            &admin_token,
        )
        .json(&json!({
            "Name": list_name, "Provider":"mdblist", "SourceUrl":mdblist_url,
            "ShowMissingItems":show_missing, "MaxItems":1, "CollectionType":"movies",
            "SourceLibraryIds":[lib_a.to_string()], "PinnedItemIds":pins,
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
        assert_eq!(updated["TotalEntries"], 1);
        assert_eq!(updated["MatchedEntries"], 0);
        let page: Value = app
            .get_auth(
                &format!("/Users/{admin_id}/Items?ParentId={target_library_id}&Recursive=true"),
                &admin_token,
            )
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let detail: Value = app
            .get_auth(
                &format!("/Users/{admin_id}/Items/{target_library_id}"),
                &admin_token,
            )
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let count = usize::from(expected.is_some());
        assert_eq!(page["TotalRecordCount"], count);
        assert_eq!(page["Items"].as_array().unwrap().len(), count);
        assert_eq!(page["Items"][0]["Name"].as_str(), expected);
        assert_eq!(detail["ChildCount"], count);
    }

    // Pins name entities, so replaying a different file of the same movie
    // must preserve both the list row and its backing virtual library.
    let alternate = insert_movie_with_tmdb(
        &pool,
        lib_a,
        "Inception",
        "27205",
        Some("tt1375666"),
        2010,
        &format!("{suffix}_alt"),
    )
    .await;
    assert_ne!(alternate, inception_id);
    assert_eq!(save(vec![inception_id.to_string()]).await, 200);
    let pinned = revisions().await;
    assert_eq!(save(vec![alternate.to_string()]).await, 200);
    assert_eq!(revisions().await, pinned);

    // A physical library can never be adopted. An explicitly detached list
    // must also refuse updates until a valid external target is restored.
    let chart = list_id.parse::<i64>().unwrap();
    let original = target_library_id.parse::<i64>().unwrap();
    assert!(matches!(
        emby_db::repo::external_lists::set_targets(&pool, chart, Some(lib_a), None).await,
        Err(emby_db::DbError::Conflict(_))
    ));
    emby_db::repo::external_lists::set_targets(&pool, chart, None, None)
        .await
        .unwrap();
    let rejected=put_auth(&app,&format!("/Linlang/ExternalLists/{list_id}"),&admin_token)
        .json(&json!({"Name":"ForeignTarget","Provider":"mdblist","SourceUrl":mdblist_url,"ShowMissingItems":true,"CollectionType":"movies","SourceLibraryIds":[lib_a.to_string()]}))
        .send().await.unwrap();
    assert_eq!(rejected.status(), 409);
    let unchanged = emby_db::repo::external_lists::get_by_id(&pool, chart)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(unchanged.name, list_name);
    assert!(!unchanged.show_missing_items);
    assert!(
        !emby_db::repo::libraries::get_by_id(&pool, lib_a)
            .await
            .unwrap()
            .unwrap()
            .is_virtual()
    );
    let stale: Value = app
        .get_auth(
            &format!("/Users/{admin_id}/Items?ParentId={original}&Recursive=true&Limit=3"),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(stale["TotalRecordCount"], 0, "{stale}");
    assert_eq!(stale["Items"], json!([]));
    let stale_detail: Value = app
        .get_auth(&format!("/Users/{admin_id}/Items/{original}"), &admin_token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(stale_detail["ChildCount"], 0);
    emby_db::repo::external_lists::set_targets(&pool, chart, Some(original), None)
        .await
        .unwrap();

    // Cleanup
    let del_resp = app
        .delete_auth(
            &format!("/Linlang/ExternalLists/{list_id}?DeleteTarget=true"),
            &admin_token,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(del_resp.status(), 204);
    let _ = emby_db::repo::libraries::delete(&pool, lib_b).await;
    let _ = emby_db::repo::libraries::delete(&pool, lib_a).await;
    let _ = emby_db::repo::users::delete(&pool, admin_id).await;
    mock_handle.abort();
}

/// Test 2: Collection output mode sync with pinned items + rank order,
/// followed by toggling `ShowMissingItems = true` to render full chart inside
/// the BoxSet collection.
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn external_list_collection_sync_with_pinned_and_full_chart() {
    let app = TestApp::spawn().await;
    app.state.runtime_config.write().await.tmdb_api_key = None;
    let pool = test_pool().await;
    let suffix = &Uuid::new_v4().simple().to_string()[..8];

    let (admin_id, admin_token, _) = app
        .create_and_login_user(&pool, &format!("el_col_admin_{suffix}"), true)
        .await;
    let lib_col = insert_test_library(&pool, &format!("ElColLib_{suffix}"), "movies").await;
    let other_lib = insert_test_library(&pool, &format!("ElCopyLib_{suffix}"), "movies").await;

    let tmdb_a = unique_tmdb_id();
    let tmdb_b = unique_tmdb_id();
    let tmdb_missing = unique_tmdb_id();
    let tmdb_pinned = unique_tmdb_id();

    let movie_a_id = insert_movie_with_tmdb(
        &pool,
        lib_col,
        "MovieA",
        &tmdb_a.to_string(),
        None,
        2021,
        suffix,
    )
    .await;
    let movie_b_id = insert_movie_with_tmdb(
        &pool,
        lib_col,
        "MovieB",
        &tmdb_b.to_string(),
        None,
        2022,
        suffix,
    )
    .await;
    let pinned_id = insert_movie_with_tmdb(
        &pool,
        lib_col,
        "PinnedMovie",
        &tmdb_pinned.to_string(),
        None,
        2020,
        suffix,
    )
    .await;

    let col_payload = json!([
        {
            "id": tmdb_b,
            "tmdb_id": tmdb_b,
            "rank": 1,
            "title": "MovieB",
            "mediatype": "movie",
            "release_year": 2022
        },
        {
            "id": tmdb_missing,
            "tmdb_id": tmdb_missing,
            "rank": 2,
            "title": "MissingMovie300",
            "mediatype": "movie",
            "release_year": 2023,
            "overview": "Not yet in local library."
        },
        {
            "id": tmdb_a,
            "tmdb_id": tmdb_a,
            "rank": 3,
            "title": "MovieA",
            "mediatype": "movie",
            "release_year": 2021
        }
    ]);
    let mock_router = Router::new().route(
        "/lists/mock/col/json",
        get(move || {
            let body = col_payload.clone();
            async move { Json(body) }
        }),
    );
    let (mock_origin, mock_handle) = spawn_mock_router(mock_router).await;
    let col_url = "http://mdblist.example.test/lists/mock/col/json";
    app.state.runtime_config.write().await.http_proxy = Some(mock_origin.clone());

    let list_name = format!("SmartBoxSet_{suffix}");
    let create_resp = app
        .post_auth("/Linlang/ExternalLists", &admin_token)
        .json(&json!({
            "Name": list_name,
            "Provider": "mdblist",
            "SourceUrl": col_url,
            "OutputMode": "collection",
            "Overview":"外部榜单简介",
            "ShowMissingItems": false,
            "CollectionType": "movies",
            "SourceLibraryIds": [lib_col.to_string()],
            "PinnedItemIds": [pinned_id.to_string()]
        }))
        .send()
        .await
        .expect("POST /Linlang/ExternalLists collection failed");
    assert_eq!(create_resp.status(), 200);
    let created: Value = create_resp.json().await.unwrap();
    let list_id = created["Id"].as_str().unwrap().to_owned();
    let target_collection_id = created["TargetCollectionId"]
        .as_str()
        .expect("TargetCollectionId")
        .to_owned();
    assert!(created["TargetLibraryId"].is_null());
    let parent =
        emby_db::repo::collections::get_by_id(&pool, target_collection_id.parse().unwrap())
            .await
            .unwrap()
            .unwrap();
    assert_eq!(parent.overview.as_deref(), Some("外部榜单简介"));
    assert!(!parent.is_locked);

    // Sync collection
    let sync_resp = app
        .post_auth(
            &format!("/Linlang/ExternalLists/{list_id}/Sync"),
            &admin_token,
        )
        .send()
        .await
        .expect("POST /Sync collection failed");
    let sync_status = sync_resp.status();
    let sync_body: Value = sync_resp.json().await.unwrap();
    assert_eq!(sync_status, 200, "collection sync failed: {sync_body}");
    assert_eq!(sync_body["TotalEntries"], 3);
    assert_eq!(sync_body["MatchedEntries"], 2);
    assert_eq!(sync_body["SyncedCollectionItems"], 3);

    let detail_count = async || {
        let detail: Value = app
            .get_auth(
                &format!("/Users/{admin_id}/Items/{target_collection_id}"),
                &admin_token,
            )
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        detail["ChildCount"].clone()
    };

    // 1. ShowMissingItems = false -> [PinnedMovie, MovieB, MovieA] in exact pinned + rank order
    let col_body: Value = app
        .get_auth(
            &format!("/Users/{admin_id}/Items?ParentId={target_collection_id}"),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(col_body["TotalRecordCount"], 3);
    assert_eq!(detail_count().await, col_body["TotalRecordCount"]);
    let col_ids: Vec<&str> = col_body["Items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["Id"].as_str().unwrap())
        .collect();
    assert_eq!(
        col_ids,
        vec![
            pinned_id.to_string(),
            movie_b_id.to_string(),
            movie_a_id.to_string(),
        ]
    );

    let scope_versions = async || {
        sqlx::query_as::<_, (String, String)>(
            "SELECT s.xmin::text, p.xmin::text
             FROM external_list_sources s JOIN external_list_pins p ON p.list_id=s.list_id
             WHERE s.list_id=$1 AND s.library_id=$2 AND p.position=0",
        )
        .bind(list_id.parse::<i64>().unwrap())
        .bind(lib_col)
        .fetch_one(&pool)
        .await
        .unwrap()
    };
    let scope_before = scope_versions().await;
    // 2. Toggle ShowMissingItems = true -> 4 items [PinnedMovie, MovieB, Missing(300, Virtual), MovieA]
    let update_resp = put_auth(
        &app,
        &format!("/Linlang/ExternalLists/{list_id}"),
        &admin_token,
    )
    .json(&json!({
        "Name": list_name,
        "Provider": "mdblist",
        "SourceUrl": col_url,
        "ShowMissingItems": true,
        "CollectionType": "movies",
        "SourceLibraryIds": [lib_col.to_string()],
        "PinnedItemIds": [pinned_id.to_string(), movie_b_id.to_string()]
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(update_resp.status(), 200);
    // Adding a second pin leaves the first pin and the existing source untouched.
    assert_eq!(scope_versions().await, scope_before);

    let full_col_body: Value = app
        .get_auth(
            &format!("/Users/{admin_id}/Items?ParentId={target_collection_id}"),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(full_col_body["TotalRecordCount"], 4);
    assert_eq!(detail_count().await, full_col_body["TotalRecordCount"]);
    let full_items = full_col_body["Items"].as_array().unwrap();
    assert_eq!(full_items.len(), 4);
    assert_eq!(full_items[0]["Id"], pinned_id.to_string());
    assert_eq!(full_items[1]["Id"], movie_b_id.to_string());
    assert_eq!(full_items[2]["LocationType"], "Virtual");
    assert_eq!(
        full_items[2]["ProviderIds"]["Tmdb"],
        tmdb_missing.to_string()
    );
    assert_eq!(full_items[2]["MediaSources"], json!([]));
    assert_eq!(full_items[3]["Id"], movie_a_id.to_string());

    // A second chart pins a different copy of B. Both charts must de-duplicate
    // their own pins against the ranks, even when projected in one BoxSet page.
    let other_b = insert_movie_with_tmdb(
        &pool,
        other_lib,
        "Other B",
        &tmdb_b.to_string(),
        None,
        2022,
        &format!("copy_{suffix}"),
    )
    .await;
    let other: Value = app
        .post_auth("/Linlang/ExternalLists", &admin_token)
        .json(&json!({
            "Name": format!("OtherBoxSet_{suffix}"), "Provider": "mdblist", "SourceUrl": col_url,
            "OutputMode": "collection", "ShowMissingItems": true, "CollectionType": "movies",
            "SourceLibraryIds": [other_lib.to_string()], "PinnedItemIds": [other_b.to_string()]
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let other_list = other["Id"].as_str().unwrap();
    let other_collection = other["TargetCollectionId"].as_str().unwrap();
    app.post_auth(
        &format!("/Linlang/ExternalLists/{other_list}/Sync"),
        &admin_token,
    )
    .send()
    .await
    .unwrap()
    .error_for_status()
    .unwrap();
    let page: Value = app.get_auth(
        &format!("/Users/{admin_id}/Items?Recursive=true&IncludeItemTypes=BoxSet&Ids={target_collection_id},{other_collection}&Fields=ChildCount,CanDelete"),
        &admin_token,
    ).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    let cards = page["Items"].as_array().unwrap();
    assert_eq!(cards.len(), 2);
    for (id, expected) in [(target_collection_id.as_str(), 4), (other_collection, 3)] {
        let card = cards.iter().find(|item| item["Id"] == id).unwrap();
        assert_eq!(card["ChildCount"], expected);
        assert_eq!(card["CanDelete"], false);
    }
    // Expand to both sources. The ranked copy of B in the first library
    // must not displace rank 2 when the user pins the other copy.
    put_auth(
        &app,
        &format!("/Linlang/ExternalLists/{other_list}"),
        &admin_token,
    )
    .json(&json!({
        "Name": format!("OtherBoxSet_{suffix}"), "Provider": "mdblist", "SourceUrl": col_url,
        "ShowMissingItems": true, "MaxItems": 2, "CollectionType": "movies",
        "SourceLibraryIds": [lib_col.to_string(), other_lib.to_string()],
        "PinnedItemIds": [other_b.to_string()]
    }))
    .send()
    .await
    .unwrap()
    .error_for_status()
    .unwrap();
    let capped: Value = app
        .get_auth(
            &format!("/Users/{admin_id}/Items?ParentId={other_collection}"),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(capped["TotalRecordCount"], 2);
    assert_eq!(capped["Items"][0]["Id"], other_b.to_string());
    assert_eq!(capped["Items"][1]["LocationType"], "Virtual");
    assert_eq!(
        capped["Items"][1]["ProviderIds"]["Tmdb"],
        tmdb_missing.to_string()
    );

    app.delete_auth(
        &format!("/Linlang/ExternalLists/{other_list}?DeleteTarget=false"),
        &admin_token,
    )
    .send()
    .await
    .unwrap()
    .error_for_status()
    .unwrap();
    // Unbinding restores ordinary collection ownership and local-only counts.
    let manual: Value = app
        .get_auth(
            &format!("/Users/{admin_id}/Items/{other_collection}"),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(manual["CanDelete"], true);
    assert_eq!(manual["ChildCount"], 1);
    assert_eq!(
        app.delete_auth(&format!("/Items/{other_collection}"), &admin_token)
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    emby_db::repo::libraries::delete(&pool, other_lib)
        .await
        .unwrap();

    // 3. Updating PinnedItemIds + ShowMissingItems=false via PUT immediately re-syncs
    //    the backing BoxSet collection without requiring a manual /Sync call
    let unpin_resp = put_auth(
        &app,
        &format!("/Linlang/ExternalLists/{list_id}"),
        &admin_token,
    )
    .json(&json!({
        "Name": list_name,
        "Provider": "mdblist",
        "SourceUrl": col_url,
        "ShowMissingItems": false,
        "CollectionType": "movies",
        "SourceLibraryIds": [lib_col.to_string()],
        "PinnedItemIds": []
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(unpin_resp.status(), 200);
    let unpin_dto: Value = unpin_resp.json().await.unwrap();
    assert_eq!(unpin_dto["MatchedEntries"], 2);

    let resynced_col: Value = app
        .get_auth(
            &format!("/Users/{admin_id}/Items?ParentId={target_collection_id}"),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(resynced_col["TotalRecordCount"], 2);
    assert_eq!(detail_count().await, resynced_col["TotalRecordCount"]);
    let resynced_ids: Vec<&str> = resynced_col["Items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["Id"].as_str().unwrap())
        .collect();
    assert_eq!(
        resynced_ids,
        vec![movie_b_id.to_string(), movie_a_id.to_string()]
    );

    // The configured pin survives type changes, but a movie pin cannot
    // appear in a TV-only collection. Re-expansion reuses the stored chart.
    for (kind, expected) in [("tvshows", vec![]), ("movies", vec![pinned_id, movie_b_id])] {
        let updated: Value = put_auth(
            &app,
            &format!("/Linlang/ExternalLists/{list_id}"),
            &admin_token,
        )
        .json(&json!({
            "Name":list_name, "Provider":"mdblist", "SourceUrl":col_url,
            "ShowMissingItems":false, "MaxItems":2, "CollectionType":kind,
            "SourceLibraryIds":[lib_col.to_string()], "PinnedItemIds":[pinned_id.to_string()]
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
        assert_eq!(updated["PinnedItemIds"], json!([pinned_id.to_string()]));
        assert!(
            updated["LastSyncedAt"].is_string(),
            "same-source type change must preserve last_synced_at"
        );
        assert_eq!(
            updated["LastSyncStatus"], "pending",
            "same-source widening must mark list pending for scheduled refresh without wiping snapshot"
        );
        assert_eq!(
            emby_db::repo::items::query_ordered_version_ids(
                &pool,
                &emby_db::repo::items::ItemQuery {
                    collection_id: Some(target_collection_id.parse().unwrap()),
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
            expected
        );
        let page: Value = app
            .get_auth(
                &format!("/Users/{admin_id}/Items?ParentId={target_collection_id}"),
                &admin_token,
            )
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let ids: Vec<_> = page["Items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["Id"].as_str().unwrap().parse::<i64>().unwrap())
            .collect();
        assert_eq!(ids, expected);
    }

    // Widened list is scheduled in due_ids when enabled & auto-refreshing,
    // and excluded when manual-only (AutoRefreshHours = 0).
    let list_id_num: i64 = list_id.parse().unwrap();
    assert!(
        emby_db::repo::external_lists::due_ids(&pool, chrono::Utc::now())
            .await
            .unwrap()
            .contains(&list_id_num),
        "widened enabled auto-refresh list must be scheduled in due_ids"
    );
    let manual_only = put_auth(
        &app,
        &format!("/Linlang/ExternalLists/{list_id}"),
        &admin_token,
    )
    .json(&json!({
        "Name": list_name, "Provider": "mdblist", "SourceUrl": col_url,
        "ShowMissingItems": false, "MaxItems": 2, "CollectionType": "movies",
        "AutoRefreshHours": 0, "Enabled": true,
        "SourceLibraryIds": [lib_col.to_string()], "PinnedItemIds": [pinned_id.to_string()]
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(manual_only.status(), 200);
    assert!(
        !emby_db::repo::external_lists::due_ids(&pool, chrono::Utc::now())
            .await
            .unwrap()
            .contains(&list_id_num),
        "manual-only list must never be scheduled in due_ids"
    );

    // Pinning an Episode (non-Movie/Series) must be rejected with 400.
    let (_pin_series_id, pin_episodes) = insert_test_series_and_episodes(
        &pool,
        lib_col,
        &format!("PinGuardShow_{suffix}"),
        unique_tmdb_id(),
        45 * 600_000_000,
        &[(1, 1, "Ep 1")],
    )
    .await;
    let bad_pin_resp = put_auth(
        &app,
        &format!("/Linlang/ExternalLists/{list_id}"),
        &admin_token,
    )
    .json(&json!({
        "Name": list_name, "Provider": "mdblist", "SourceUrl": col_url,
        "ShowMissingItems": false, "MaxItems": 2, "CollectionType": "mixed",
        "SourceLibraryIds": [lib_col.to_string()], "PinnedItemIds": [pin_episodes[0].to_string()]
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(
        bad_pin_resp.status(),
        StatusCode::BAD_REQUEST,
        "Episode pin must be rejected with 400"
    );

    // Cleanup
    app.state.runtime_config.write().await.http_proxy = None;
    let del_resp = app
        .delete_auth(
            &format!("/Linlang/ExternalLists/{list_id}?DeleteTarget=true"),
            &admin_token,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(del_resp.status(), 204);
    let _ = emby_db::repo::libraries::delete(&pool, lib_col).await;
    let _ = emby_db::repo::users::delete(&pool, admin_id).await;
    mock_handle.abort();
}

/// Test 3: Per-user ACL isolation across source libraries + TMDB List provider.
/// A restricted user who can access `LibA` + the virtual library (but NOT `LibB`)
/// never sees `LibB`'s local movie ID or playback metadata, even when
/// `ShowMissingItems = true`.
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn external_list_acl_isolation_and_tmdb_list_provider() {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = &Uuid::new_v4().simple().to_string()[..8];

    let (admin_id, admin_token, _) = app
        .create_and_login_user(&pool, &format!("el_acl_admin_{suffix}"), true)
        .await;
    let lib_a = insert_test_library(&pool, &format!("ElAclA_{suffix}"), "movies").await;
    let lib_b = insert_test_library(&pool, &format!("ElAclB_{suffix}"), "movies").await;

    let tmdb_a = unique_tmdb_id();
    let tmdb_b = unique_tmdb_id();
    let movie_a_id = insert_movie_with_tmdb(
        &pool,
        lib_a,
        &format!("AclMovieA_{suffix}"),
        &tmdb_a.to_string(),
        None,
        2023,
        suffix,
    )
    .await;
    let movie_b_id = insert_movie_with_tmdb(
        &pool,
        lib_b,
        &format!("AclMovieB_{suffix}"),
        &tmdb_b.to_string(),
        None,
        2024,
        suffix,
    )
    .await;

    let tmdb_list_id = "8251";
    // Two identical movies fill the raw first page, and page two contains
    // only TV. The second distinct movie must still be fetched from page three.
    use axum::extract::Query;
    use std::collections::HashMap;
    let first = json!({
        "id": tmdb_a, "media_type": "movie", "title": format!("AclMovieA_{suffix}"),
        "original_title": format!("AclMovieA_{suffix}"), "release_date": "2023-05-01",
        "overview": "Authorized movie in LibA.", "vote_average": 8.4, "poster_path": "/movie_a.jpg"
    });
    let last = json!({
        "id": tmdb_b, "media_type": "movie", "title": format!("AclMovieB_{suffix}"),
        "original_title": format!("AclMovieB_{suffix}"), "release_date": "2024-02-15",
        "overview": "Unauthorized movie in LibB.", "vote_average": 8.7, "poster_path": "/movie_b.jpg"
    });
    let mock_router = Router::new().route(
        "/3/list/{id}",
        get(move |Query(q): Query<HashMap<String, String>>| {
            let page = q["page"].parse::<u32>().unwrap();
            let items = match page {
                1 => json!([first, first]),
                2 => json!([{"id": 73, "media_type":"tv","name":"Filtered show"}]),
                3 => json!([last]),
                _ => panic!("unexpected TMDB list page {page}"),
            };
            async move {
                Json(
                    json!({"id":8251, "page":page, "total_pages":3, "item_count":4, "items":items}),
                )
            }
        }),
    );
    let (mock_origin, mock_handle) = spawn_mock_router(mock_router).await;
    {
        let mut cfg = app.state.runtime_config.write().await;
        cfg.http_proxy = Some(mock_origin.clone());
        cfg.tmdb_api_key = Some("test_tmdb_acl_key".into());
        cfg.tmdb_api_base_override = Some("http://api.themoviedb.org".into());
    }

    let list_name = format!("TmdbAclChart_{suffix}");
    let tmdb_canonical_url = format!("https://www.themoviedb.org/list/{tmdb_list_id}");
    let create_resp = app
        .post_auth("/Linlang/ExternalLists", &admin_token)
        .json(&json!({
            "Name": list_name,
            "Provider": "tmdb_list",
            "SourceUrl": tmdb_canonical_url,
            "SourceListId": tmdb_list_id,
            "OutputMode": "virtual_library",
            "ShowMissingItems": false,
            "MaxItems": 2,
            "CollectionType": "movies",
            "SourceLibraryIds": [lib_a.to_string(), lib_b.to_string()]
        }))
        .send()
        .await
        .expect("POST /Linlang/ExternalLists tmdb_list failed");
    let create_status = create_resp.status();
    let created: Value = create_resp.json().await.unwrap();
    assert_eq!(create_status, 200, "create tmdb_list failed: {created}");
    let list_id = created["Id"].as_str().unwrap().to_owned();
    let target_library_id: i64 = created["TargetLibraryId"]
        .as_str()
        .expect("TargetLibraryId")
        .parse()
        .unwrap();

    // Sync TMDB list
    let sync_resp = app
        .post_auth(
            &format!("/Linlang/ExternalLists/{list_id}/Sync"),
            &admin_token,
        )
        .send()
        .await
        .expect("POST /Sync tmdb_list failed");
    let sync_status = sync_resp.status();
    let sync_body: Value = sync_resp.json().await.unwrap();
    assert_eq!(sync_status, 200, "tmdb sync failed: {sync_body}");
    assert_eq!(sync_body["TotalEntries"], 2);
    assert_eq!(sync_body["MatchedEntries"], 2);

    // The same ranks in a second virtual library must only match copies in B.
    let second: Value = app
        .post_auth("/Linlang/ExternalLists", &admin_token)
        .json(&json!({
            "Name": format!("TmdbBOnly_{suffix}"),
            "Provider": "tmdb_list", "SourceUrl": tmdb_canonical_url,
            "SourceListId": tmdb_list_id, "OutputMode": "virtual_library",
            "ShowMissingItems": false, "MaxItems": 2, "CollectionType": "movies",
            "SourceLibraryIds": [lib_b.to_string()], "SyncNow": true
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(second["MatchedEntries"], 1);
    let second_list = second["Id"].as_str().unwrap();
    let second_library: i64 = second["TargetLibraryId"].as_str().unwrap().parse().unwrap();

    // U1 sees both virtual libraries but only the physical source A.
    let (u1_id, u1_token) = create_restricted_user(
        &app,
        &pool,
        &format!("el_acl_u1_{suffix}"),
        &[lib_a, target_library_id, second_library],
    )
    .await;
    let check_root = async |expected: i64| {
        let page: Value = app
            .get_auth(
                &format!("/Users/{u1_id}/Items?Fields=ChildCount&EnableImages=false"),
                &u1_token,
            )
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let roots = page["Items"].as_array().unwrap();
        for (id, count) in [
            (lib_a, 1),
            (target_library_id, expected),
            (second_library, 0),
        ] {
            let id = id.to_string();
            let root = roots.iter().find(|item| item["Id"] == id).unwrap();
            assert_eq!(root["ChildCount"], count, "{root}");
        }
    };
    check_root(1).await;

    // 1. ShowMissingItems = false -> U1 sees ONLY MovieA, NEVER MovieB
    let u1_owned_body: Value = app
        .get_auth(
            &format!("/Users/{u1_id}/Items?ParentId={target_library_id}&Recursive=true"),
            &u1_token,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(u1_owned_body["TotalRecordCount"], 1);
    let u1_owned_items = u1_owned_body["Items"].as_array().unwrap();
    assert_eq!(u1_owned_items.len(), 1);
    assert_eq!(u1_owned_items[0]["Id"], movie_a_id.to_string());

    // 2. ShowMissingItems = true -> MovieB from unauthorized LibB MUST appear as
    //    unplayable LocationType: "Virtual" and NEVER leak LibB's local version ID
    let update_resp = put_auth(
        &app,
        &format!("/Linlang/ExternalLists/{list_id}"),
        &admin_token,
    )
    .json(&json!({
        "Name": list_name,
        "Provider": "tmdb_list",
        "SourceUrl": tmdb_canonical_url,
        "SourceListId": tmdb_list_id,
        "ShowMissingItems": true,
        "CollectionType": "movies",
        "SourceLibraryIds": [lib_a.to_string(), lib_b.to_string()]
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(update_resp.status(), 200);

    let u1_full_body: Value = app
        .get_auth(
            &format!("/Users/{u1_id}/Items?ParentId={target_library_id}&Recursive=true"),
            &u1_token,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(u1_full_body["TotalRecordCount"], 2);
    let u1_full_items = u1_full_body["Items"].as_array().unwrap();
    assert_eq!(u1_full_items.len(), 2);

    assert_eq!(u1_full_items[0]["Id"], movie_a_id.to_string());
    assert_ne!(
        u1_full_items[0].get("LocationType").and_then(Value::as_str),
        Some("Virtual")
    );

    assert_eq!(u1_full_items[1]["LocationType"], "Virtual");
    assert_eq!(u1_full_items[1]["MediaSources"], json!([]));
    assert_ne!(
        u1_full_items[1]["Id"].as_str(),
        Some(movie_b_id.to_string().as_str()),
        "unauthorized LibB media_version ID must never leak"
    );
    assert_eq!(u1_full_items[1]["ProviderIds"]["Tmdb"], tmdb_b.to_string());
    check_root(2).await;

    // Cleanup
    {
        let mut cfg = app.state.runtime_config.write().await;
        cfg.http_proxy = None;
        cfg.tmdb_api_key = None;
        cfg.tmdb_api_base_override = None;
    }
    app.delete_auth(
        &format!("/Linlang/ExternalLists/{second_list}?DeleteTarget=true"),
        &admin_token,
    )
    .send()
    .await
    .unwrap()
    .error_for_status()
    .unwrap();
    let del_resp = app
        .delete_auth(
            &format!("/Linlang/ExternalLists/{list_id}?DeleteTarget=true"),
            &admin_token,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(del_resp.status(), 204);
    let _ = emby_db::repo::libraries::delete(&pool, lib_a).await;
    let _ = emby_db::repo::libraries::delete(&pool, lib_b).await;
    let _ = emby_db::repo::users::delete(&pool, u1_id).await;
    let _ = emby_db::repo::users::delete(&pool, admin_id).await;
    mock_handle.abort();
}

/// Test 4: Non-admin 403 authorization on `/Linlang/ExternalLists*`, built-in
/// presets endpoint (>= 3 presets), and `DELETE ?DeleteTarget=true` removing
/// both the external list record and its backing virtual library / collection.
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn external_list_admin_auth_crud_and_delete_target() {
    use emby_core::state::MediaResourceKind;

    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = &Uuid::new_v4().simple().to_string()[..8];

    let (admin_id, admin_token, _) = app
        .create_and_login_user(&pool, &format!("el_auth_admin_{suffix}"), true)
        .await;
    let (member_id, member_token, _) = app
        .create_and_login_user(&pool, &format!("el_auth_member_{suffix}"), false)
        .await;

    // 1. Non-admin gets 403 across all /Linlang/ExternalLists* endpoints
    assert_eq!(
        app.get_auth("/Linlang/ExternalLists", &member_token)
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        app.post_auth("/Linlang/ExternalLists", &member_token)
            .json(&json!({
                "Name": "Unauthorized",
                "Provider": "mdblist",
                "SourceUrl": "https://mdblist.com/lists/example/test/json"
            }))
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        put_auth(&app, "/Linlang/ExternalLists/1", &member_token)
            .json(&json!({
                "Name": "Unauthorized",
                "Provider": "mdblist",
                "SourceUrl": "https://mdblist.com/lists/example/test/json"
            }))
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        app.delete_auth("/Linlang/ExternalLists/1", &member_token)
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        app.post_auth("/Linlang/ExternalLists/1/Sync", &member_token)
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        app.get_auth("/Linlang/ExternalLists/Presets", &member_token)
            .send()
            .await
            .unwrap()
            .status(),
        403
    );

    // 2. Presets endpoint returns >= 3 presets
    let presets_resp = app
        .get_auth("/Linlang/ExternalLists/Presets", &admin_token)
        .send()
        .await
        .unwrap();
    assert_eq!(presets_resp.status(), 200);
    let presets_body: Value = presets_resp.json().await.unwrap();
    let presets = presets_body["Items"].as_array().expect("Presets Items");
    assert!(
        presets.len() >= 3,
        "expected >= 3 presets, got {}",
        presets.len()
    );

    // 3. Create virtual_library and collection external lists
    let vlib_created: Value = app
        .post_auth("/Linlang/ExternalLists", &admin_token)
        .json(&json!({
            "Name": format!("CrudVlib_{suffix}"),
            "Provider": "mdblist",
            "SourceUrl": "https://mdblist.com/lists/example/crud-vlib/json",
            "OutputMode": "virtual_library",
            "CollectionType": "movies",
            "ShowMissingItems": true
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let vlib_list_id: i64 = vlib_created["Id"].as_str().unwrap().parse().unwrap();
    let target_lib_id: i64 = vlib_created["TargetLibraryId"]
        .as_str()
        .expect("TargetLibraryId")
        .parse()
        .unwrap();

    let col_created: Value = app
        .post_auth("/Linlang/ExternalLists", &admin_token)
        .json(&json!({
            "Name": format!("CrudCol_{suffix}"),
            "Provider": "mdblist",
            "SourceUrl": "https://mdblist.com/lists/example/crud-col/json",
            "OutputMode": "collection",
            "CollectionType": "movies",
            "ShowMissingItems": false
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let col_list_id: i64 = col_created["Id"].as_str().unwrap().parse().unwrap();
    let target_col_id: i64 = col_created["TargetCollectionId"]
        .as_str()
        .expect("TargetCollectionId")
        .parse()
        .unwrap();
    let cache = &app.state.media_cache;
    assert_eq!(
        cache.cached_media_resource_kind(target_lib_id),
        Some(MediaResourceKind::Library)
    );
    assert_eq!(
        cache.cached_media_resource_kind(target_col_id),
        Some(MediaResourceKind::Collection)
    );

    // Both appear in GET /Linlang/ExternalLists and their targets exist in DB
    let listed: Value = app
        .get_auth("/Linlang/ExternalLists", &admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let list_items = listed["Items"].as_array().unwrap();
    assert!(
        list_items
            .iter()
            .any(|item| item["Id"].as_str() == Some(vlib_list_id.to_string().as_str()))
    );
    assert!(
        list_items
            .iter()
            .any(|item| item["Id"].as_str() == Some(col_list_id.to_string().as_str()))
    );
    assert!(
        emby_db::repo::libraries::get_by_id(&pool, target_lib_id)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        emby_db::repo::collections::get_by_id(&pool, target_col_id)
            .await
            .unwrap()
            .is_some()
    );

    // Both ordinary deletion endpoints must preserve the list and its target.
    for path in [
        format!("/Library/VirtualFolders?Id={target_lib_id}"),
        format!("/Linlang/VirtualLibraries/{target_lib_id}"),
    ] {
        let response = app.delete_auth(&path, &admin_token).send().await.unwrap();
        assert_eq!(response.status(), 400, "{path}");
        assert!(
            response
                .text()
                .await
                .unwrap()
                .contains("外部榜单驱动的虚拟媒体库请通过 /Linlang/ExternalLists 接口管理")
        );
        let list = emby_db::repo::external_lists::get_by_id(&pool, vlib_list_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(list.target_library_id, Some(target_lib_id));
        assert_eq!(
            cache.cached_media_resource_kind(target_lib_id),
            Some(MediaResourceKind::Library)
        );
    }

    // 4. DELETE ?DeleteTarget=true removes both the external list and backing targets
    let del_vlib = app
        .delete_auth(
            &format!("/Linlang/ExternalLists/{vlib_list_id}?DeleteTarget=true"),
            &admin_token,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(del_vlib.status(), 204);
    assert_eq!(cache.cached_media_resource_kind(target_lib_id), None);
    assert!(
        emby_db::repo::external_lists::get_by_id(&pool, vlib_list_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        emby_db::repo::libraries::get_by_id(&pool, target_lib_id)
            .await
            .unwrap()
            .is_none()
    );

    let del_col = app
        .delete_auth(
            &format!("/Linlang/ExternalLists/{col_list_id}?DeleteTarget=true"),
            &admin_token,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(del_col.status(), 204);
    assert_eq!(cache.cached_media_resource_kind(target_col_id), None);
    assert!(
        emby_db::repo::external_lists::get_by_id(&pool, col_list_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        emby_db::repo::collections::get_by_id(&pool, target_col_id)
            .await
            .unwrap()
            .is_none()
    );

    let _ = emby_db::repo::users::delete(&pool, admin_id).await;
    let _ = emby_db::repo::users::delete(&pool, member_id).await;
}

/// Test 5 (Critical #1): SSRF rejection on loopback/private/cloud-metadata URLs
/// and redirect hops, TMDB API host pinning so `tmdb_api_key` never leaves
/// `api.themoviedb.org`, and `api_key` secret redaction in persisted `last_error`.
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn external_list_ssrf_protection_tmdb_host_pinning_and_error_redaction() {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = &Uuid::new_v4().simple().to_string()[..8];

    let (admin_id, admin_token, _) = app
        .create_and_login_user(&pool, &format!("el_ssrf_admin_{suffix}"), true)
        .await;

    // 1. Direct SSRF targets rejected at validation time (400)
    for bad_url in [
        "http://127.0.0.1:8080/lists/a/b/json",
        "http://10.0.0.1/lists/a/b/json",
        "http://169.254.169.254/latest/meta-data/",
        "http://localhost/lists/a/b/json",
        "http://[::1]/lists/a/b/json",
    ] {
        let resp = app
            .post_auth("/Linlang/ExternalLists", &admin_token)
            .json(&json!({
                "Name": format!("SsrfBad_{suffix}"),
                "Provider": "mdblist",
                "SourceUrl": bad_url,
                "OutputMode": "virtual_library",
                "CollectionType": "movies",
                "SyncNow": false
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 400, "expected 400 for SSRF URL {bad_url}");
    }

    // 2. Non-TMDB SourceUrl rejected for tmdb_list provider (400)
    let bad_tmdb_resp = app
        .post_auth("/Linlang/ExternalLists", &admin_token)
        .json(&json!({
            "Name": format!("BadTmdbUrl_{suffix}"),
            "Provider": "tmdb_list",
            "SourceUrl": "https://evil.example.com/list/8251",
            "SourceListId": "8251",
            "OutputMode": "virtual_library",
            "CollectionType": "movies",
            "SyncNow": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_tmdb_resp.status(), 400);

    // 3. Redirect-to-loopback / redirect-to-metadata blocked during sync
    let trap_hits = Arc::new(AtomicUsize::new(0));
    let trap_hits_clone = Arc::clone(&trap_hits);
    let trap_router = Router::new().route(
        "/secret",
        get(move || {
            trap_hits_clone.fetch_add(1, Ordering::SeqCst);
            async { Json(json!([])) }
        }),
    );
    let (trap_origin, trap_handle) = spawn_mock_router(trap_router).await;
    let trap_target = format!("{trap_origin}/secret");

    let recorded_hosts: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let recorded_hosts_clone = Arc::clone(&recorded_hosts);
    let proxy_router = Router::new()
        .route(
            "/redirect-loopback",
            get(move || {
                let target = trap_target.clone();
                async move { (StatusCode::FOUND, [(header::LOCATION, target)]).into_response() }
            }),
        )
        .route(
            "/redirect-metadata",
            get(|| async {
                (
                    StatusCode::FOUND,
                    [(header::LOCATION, "http://169.254.169.254/latest/meta-data/")],
                )
                    .into_response()
            }),
        )
        .route(
            "/3/list/{id}",
            get(move |uri: Uri| {
                let hosts = Arc::clone(&recorded_hosts_clone);
                async move {
                    if let Some(host) = uri.host() {
                        hosts.lock().unwrap().push(host.to_owned());
                    }
                    (
                        StatusCode::BAD_GATEWAY,
                        "upstream error with api_key=leak_test",
                    )
                }
            }),
        )
        .route(
            "/4/list/{id}",
            get(|| async { (StatusCode::BAD_GATEWAY, "upstream v4 failure") }),
        );
    let (proxy_origin, proxy_handle) = spawn_mock_router(proxy_router).await;
    let secret_tmdb_key = "super_secret_tmdb_token_987654";
    {
        let mut cfg = app.state.runtime_config.write().await;
        cfg.http_proxy = Some(proxy_origin.clone());
        cfg.tmdb_api_key = Some(secret_tmdb_key.into());
        cfg.tmdb_api_base_override = Some("http://api.themoviedb.org".into());
    }

    // 3a. Redirect to loopback
    let redir_created: Value = app
        .post_auth("/Linlang/ExternalLists", &admin_token)
        .json(&json!({
            "Name": format!("SsrfRedir_{suffix}"),
            "Provider": "mdblist",
            "SourceUrl": "http://mdblist.example.test/redirect-loopback",
            "OutputMode": "virtual_library",
            "CollectionType": "movies",
            "SyncNow": false
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let redir_id: i64 = redir_created["Id"].as_str().unwrap().parse().unwrap();
    let redir_sync = app
        .post_auth(
            &format!("/Linlang/ExternalLists/{redir_id}/Sync"),
            &admin_token,
        )
        .send()
        .await
        .unwrap();
    assert!(
        !redir_sync.status().is_success(),
        "redirect to loopback must fail sync, got {}",
        redir_sync.status()
    );
    assert_eq!(
        trap_hits.load(Ordering::SeqCst),
        0,
        "loopback trap server must NEVER be contacted via redirect"
    );

    // 3b. Redirect to cloud metadata 169.254.169.254
    let meta_created: Value = app
        .post_auth("/Linlang/ExternalLists", &admin_token)
        .json(&json!({
            "Name": format!("SsrfMeta_{suffix}"),
            "Provider": "mdblist",
            "SourceUrl": "http://mdblist.example.test/redirect-metadata",
            "OutputMode": "virtual_library",
            "CollectionType": "movies",
            "SyncNow": false
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let meta_id: i64 = meta_created["Id"].as_str().unwrap().parse().unwrap();
    let meta_sync = app
        .post_auth(
            &format!("/Linlang/ExternalLists/{meta_id}/Sync"),
            &admin_token,
        )
        .send()
        .await
        .unwrap();
    assert!(
        !meta_sync.status().is_success(),
        "redirect to 169.254.169.254 must fail sync"
    );

    // 4. TMDB host pinning (even with tampered DB source_url) & secret redaction in last_error
    let tmdb_created: Value = app
        .post_auth("/Linlang/ExternalLists", &admin_token)
        .json(&json!({
            "Name": format!("TmdbPinned_{suffix}"),
            "Provider": "tmdb_list",
            "SourceUrl": "https://www.themoviedb.org/list/9999",
            "SourceListId": "9999",
            "OutputMode": "virtual_library",
            "CollectionType": "movies",
            "SyncNow": false
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tmdb_id: i64 = tmdb_created["Id"].as_str().unwrap().parse().unwrap();
    // Simulate a legacy or tampered row containing an attacker host in source_url
    sqlx::query(
        "UPDATE external_lists SET source_url = 'http://attacker.example.test' WHERE id = $1",
    )
    .bind(tmdb_id)
    .execute(&pool)
    .await
    .unwrap();

    let tmdb_sync = app
        .post_auth(
            &format!("/Linlang/ExternalLists/{tmdb_id}/Sync"),
            &admin_token,
        )
        .send()
        .await
        .unwrap();
    assert!(
        !tmdb_sync.status().is_success(),
        "failing upstream TMDB sync should return error status"
    );

    let hosts = recorded_hosts.lock().unwrap().clone();
    assert!(
        !hosts.is_empty(),
        "TMDB sync should have attempted api.themoviedb.org"
    );
    assert!(
        hosts.iter().all(|h| h == "api.themoviedb.org"),
        "TMDB requests must ONLY ever go to api.themoviedb.org, got {hosts:?}"
    );

    let row = emby_db::repo::external_lists::get_by_id(&pool, tmdb_id)
        .await
        .unwrap()
        .expect("external list row");
    assert_eq!(row.last_sync_status, "error");
    let last_error = row.last_error.unwrap_or_default();
    assert!(
        !last_error.contains(secret_tmdb_key),
        "last_error must never leak tmdb_api_key: {last_error}"
    );
    assert!(
        !last_error.contains("api_key="),
        "last_error must never leak raw api_key query param: {last_error}"
    );

    // Cleanup
    {
        let mut cfg = app.state.runtime_config.write().await;
        cfg.http_proxy = None;
        cfg.tmdb_api_key = None;
        cfg.tmdb_api_base_override = None;
    }
    for id in [redir_id, meta_id, tmdb_id] {
        let _ = app
            .delete_auth(
                &format!("/Linlang/ExternalLists/{id}?DeleteTarget=true"),
                &admin_token,
            )
            .send()
            .await;
    }
    let _ = emby_db::repo::users::delete(&pool, admin_id).await;
    proxy_handle.abort();
    trap_handle.abort();
}

/// Test 6 (Critical #2): Authorization checks on virtual external list item details,
/// proxied poster images, and full-chart collection browse for restricted non-admin
/// users and when `ShowMissingItems = false`.
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn external_list_virtual_item_and_collection_authorization_guards() {
    let app = TestApp::spawn().await;
    app.state.runtime_config.write().await.tmdb_api_key = None;
    let pool = test_pool().await;
    let suffix = &Uuid::new_v4().simple().to_string()[..8];

    let (admin_id, admin_token, _) = app
        .create_and_login_user(&pool, &format!("el_authz_admin_{suffix}"), true)
        .await;
    let lib_a = insert_test_library(&pool, &format!("ElAuthzA_{suffix}"), "movies").await;
    let lib_b = insert_test_library(&pool, &format!("ElAuthzB_{suffix}"), "movies").await;

    let tmdb_b = unique_tmdb_id();
    let tmdb_missing = unique_tmdb_id();
    let _movie_b_id = insert_movie_with_tmdb(
        &pool,
        lib_b,
        &format!("AuthzMovieB_{suffix}"),
        &tmdb_b.to_string(),
        None,
        2023,
        suffix,
    )
    .await;

    let png_bytes = tiny_png_bytes();
    let list_payload = json!([
        {
            "id": tmdb_b,
            "tmdb_id": tmdb_b,
            "rank": 1,
            "title": format!("AuthzMovieB_{suffix}"),
            "mediatype": "movie",
            "release_year": 2023
        },
        {
            "id": tmdb_missing,
            "tmdb_id": tmdb_missing,
            "rank": 2,
            "title": format!("AuthzMissing_{suffix}"),
            "mediatype": "movie",
            "release_year": 2024,
            "poster_url": "http://posters.example.com/posters/authz.png"
        }
    ]);
    let mock_router = Router::new()
        .route(
            "/lists/mock/authz/json",
            get(move || {
                let body = list_payload.clone();
                async move { Json(body) }
            }),
        )
        .route(
            "/posters/{name}",
            get(move |AxumPath(_name): AxumPath<String>| {
                let bytes = png_bytes.clone();
                async move {
                    (StatusCode::OK, [(header::CONTENT_TYPE, "image/png")], bytes).into_response()
                }
            }),
        );
    let (mock_origin, mock_handle) = spawn_mock_router(mock_router).await;
    app.state.runtime_config.write().await.http_proxy = Some(mock_origin.clone());
    let list_url = "http://mdblist.example.test/lists/mock/authz/json";

    // Create virtual_library-mode list & collection-mode list (both sourced from lib_b)
    let vlib_created: Value = app
        .post_auth("/Linlang/ExternalLists", &admin_token)
        .json(&json!({
            "Name": format!("AuthzVlib_{suffix}"),
            "Provider": "mdblist",
            "SourceUrl": list_url,
            "OutputMode": "virtual_library",
            "ShowMissingItems": true,
            "CollectionType": "movies",
            "SourceLibraryIds": [lib_b.to_string()],
            "SyncNow": false
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let vlib_list_id = vlib_created["Id"].as_str().unwrap().to_owned();
    let target_vlib_id = vlib_created["TargetLibraryId"].as_str().unwrap().to_owned();
    assert_eq!(
        app.post_auth(
            &format!("/Linlang/ExternalLists/{vlib_list_id}/Sync"),
            &admin_token
        )
        .send()
        .await
        .unwrap()
        .status(),
        200
    );

    let col_created: Value = app
        .post_auth("/Linlang/ExternalLists", &admin_token)
        .json(&json!({
            "Name": format!("AuthzCol_{suffix}"),
            "Provider": "mdblist",
            "SourceUrl": list_url,
            "OutputMode": "collection",
            "ShowMissingItems": true,
            "CollectionType": "movies",
            "SourceLibraryIds": [lib_b.to_string()],
            "SyncNow": false
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let col_list_id = col_created["Id"].as_str().unwrap().to_owned();
    let target_col_id = col_created["TargetCollectionId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        app.post_auth(
            &format!("/Linlang/ExternalLists/{col_list_id}/Sync"),
            &admin_token
        )
        .send()
        .await
        .unwrap()
        .status(),
        200
    );

    // Discover the virtual item IDs as admin
    let vlib_items: Value = app
        .get_auth(
            &format!("/Users/{admin_id}/Items?ParentId={target_vlib_id}&Recursive=true"),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let virtual_vlib_item_id = vlib_items["Items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["LocationType"] == "Virtual")
        .expect("virtual item in vlib")["Id"]
        .as_str()
        .unwrap()
        .to_owned();

    let col_items: Value = app
        .get_auth(
            &format!("/Users/{admin_id}/Items?ParentId={target_col_id}"),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let virtual_col_item_id = col_items["Items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["LocationType"] == "Virtual")
        .expect("virtual item in collection")["Id"]
        .as_str()
        .unwrap()
        .to_owned();

    // Restricted users:
    // - u_none: 0 enabled folders
    // - u_only_a: enabled ONLY lib_a (no access to target_vlib_id or lib_b)
    // - u_with_b: enabled lib_b (authorized for collection)
    let (u_none_id, u_none_token) =
        create_restricted_user(&app, &pool, &format!("el_unone_{suffix}"), &[]).await;
    let (u_only_a_id, u_only_a_token) =
        create_restricted_user(&app, &pool, &format!("el_uonlya_{suffix}"), &[lib_a]).await;
    let (u_with_b_id, u_with_b_token) =
        create_restricted_user(&app, &pool, &format!("el_uwithb_{suffix}"), &[lib_b]).await;

    // 1. Unauthorized user denied on virtual_library virtual item detail & image
    assert_eq!(
        app.get_auth(
            &format!("/Users/{u_only_a_id}/Items/{virtual_vlib_item_id}"),
            &u_only_a_token
        )
        .send()
        .await
        .unwrap()
        .status(),
        404
    );
    assert_eq!(
        app.get_auth(
            &format!("/Items/{virtual_vlib_item_id}/Images/Primary"),
            &u_only_a_token
        )
        .send()
        .await
        .unwrap()
        .status(),
        404
    );

    // 2. Unauthorized users (0 libraries or only unrelated lib_a) denied on collection
    //    browse, collection virtual item detail, and collection virtual item image
    for (uid, tok) in [(&u_none_id, &u_none_token), (&u_only_a_id, &u_only_a_token)] {
        let browse_status = app
            .get_auth(&format!("/Users/{uid}/Items?ParentId={target_col_id}"), tok)
            .send()
            .await
            .unwrap()
            .status();
        assert_eq!(
            browse_status, 404,
            "unauthorized user must not enumerate collection virtual items"
        );
        assert_eq!(
            app.get_auth(&format!("/Users/{uid}/Items/{virtual_col_item_id}"), tok)
                .send()
                .await
                .unwrap()
                .status(),
            404
        );
        assert_eq!(
            app.get_auth(&format!("/Items/{virtual_col_item_id}/Images/Primary"), tok)
                .send()
                .await
                .unwrap()
                .status(),
            404
        );
    }

    // 3. Authorized non-admin user with lib_b CAN view collection + virtual item detail & image
    assert_eq!(
        app.get_auth(
            &format!("/Users/{u_with_b_id}/Items?ParentId={target_col_id}"),
            &u_with_b_token
        )
        .send()
        .await
        .unwrap()
        .status(),
        200
    );
    assert_eq!(
        app.get_auth(
            &format!("/Users/{u_with_b_id}/Items/{virtual_col_item_id}"),
            &u_with_b_token
        )
        .send()
        .await
        .unwrap()
        .status(),
        200
    );
    assert_eq!(
        app.get_auth(
            &format!("/Items/{virtual_col_item_id}/Images/Primary"),
            &u_with_b_token
        )
        .send()
        .await
        .unwrap()
        .status(),
        200
    );

    // 3a (M5-OPT-7): External virtual artwork uses managed cache + scaling + nosniff + 304.
    let img_resp = app
        .get_auth(
            &format!("/Items/{virtual_col_item_id}/Images/Primary?maxWidth=16"),
            &u_with_b_token,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(img_resp.status(), 200);
    assert_eq!(
        img_resp
            .headers()
            .get("x-content-type-options")
            .and_then(|v| v.to_str().ok()),
        Some("nosniff")
    );
    let img_etag = img_resp
        .headers()
        .get("etag")
        .and_then(|v| v.to_str().ok())
        .expect("cached external artwork must emit ETag")
        .to_owned();
    let cond_resp = app
        .get_auth(
            &format!("/Items/{virtual_col_item_id}/Images/Primary?maxWidth=16"),
            &u_with_b_token,
        )
        .header("If-None-Match", &img_etag)
        .send()
        .await
        .unwrap();
    assert_eq!(cond_resp.status(), 304);

    // 3b (M5-P1-12): A duplicate copy of the same canonical movie in unselected lib_a
    // must NOT authorize u_only_a to see or open AuthzCol (which is scoped only to lib_b),
    // and static fallback (ShowMissingItems=false) must keep child selection inside lib_b.
    let _dup_in_a = insert_movie_with_tmdb(
        &pool,
        lib_a,
        &format!("AuthzMovieB_DupA_{suffix}"),
        &tmdb_b.to_string(),
        None,
        2023,
        &format!("{suffix}_dupa"),
    )
    .await;
    assert_eq!(
        app.get_auth(
            &format!("/Users/{u_only_a_id}/Items?ParentId={target_col_id}"),
            &u_only_a_token,
        )
        .send()
        .await
        .unwrap()
        .status(),
        404,
        "duplicate copy in unselected lib_a must not authorize external collection"
    );
    let u_only_a_boxsets: Value = app
        .get_auth(
            &format!(
                "/Users/{u_only_a_id}/Items?Recursive=true&IncludeItemTypes=BoxSet&Ids={target_col_id}"
            ),
            &u_only_a_token,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        u_only_a_boxsets["TotalRecordCount"], 0,
        "external collection scoped to lib_b must not appear for u_only_a via lib_a duplicate"
    );
    assert_eq!(
        app.get_auth(
            &format!("/Items/{target_col_id}/Images/Primary"),
            &u_only_a_token,
        )
        .send()
        .await
        .unwrap()
        .status(),
        404,
        "external collection artwork must not be authorized via lib_a duplicate"
    );

    // 3c (M5-P2-15): Lowering MaxItems=1 pushes rank-2 virtual_vlib_item_id outside
    // the active chart window — direct detail and image MUST return 404 even for admin.
    assert_eq!(
        put_auth(
            &app,
            &format!("/Linlang/ExternalLists/{vlib_list_id}"),
            &admin_token
        )
        .json(&json!({
            "Name": format!("AuthzVlib_{suffix}"),
            "Provider": "mdblist",
            "SourceUrl": list_url,
            "ShowMissingItems": true,
            "MaxItems": 1,
            "CollectionType": "movies",
            "SourceLibraryIds": [lib_b.to_string()]
        }))
        .send()
        .await
        .unwrap()
        .status(),
        200
    );
    assert_eq!(
        app.get_auth(
            &format!("/Users/{admin_id}/Items/{virtual_vlib_item_id}"),
            &admin_token
        )
        .send()
        .await
        .unwrap()
        .status(),
        404,
        "virtual item outside MaxItems window must return 404"
    );
    assert_eq!(
        app.get_auth(
            &format!("/Items/{virtual_vlib_item_id}/Images/Primary"),
            &admin_token
        )
        .send()
        .await
        .unwrap()
        .status(),
        404,
        "virtual item artwork outside MaxItems window must return 404"
    );

    // 4. Turning off ShowMissingItems denies virtual item detail & image even for admin
    assert_eq!(
        put_auth(
            &app,
            &format!("/Linlang/ExternalLists/{vlib_list_id}"),
            &admin_token
        )
        .json(&json!({
            "Name": format!("AuthzVlib_{suffix}"),
            "Provider": "mdblist",
            "SourceUrl": list_url,
            "ShowMissingItems": false,
            "CollectionType": "movies",
            "SourceLibraryIds": [lib_b.to_string()]
        }))
        .send()
        .await
        .unwrap()
        .status(),
        200
    );
    assert_eq!(
        app.get_auth(
            &format!("/Users/{admin_id}/Items/{virtual_vlib_item_id}"),
            &admin_token
        )
        .send()
        .await
        .unwrap()
        .status(),
        404
    );
    assert_eq!(
        app.get_auth(
            &format!("/Items/{virtual_vlib_item_id}/Images/Primary"),
            &admin_token
        )
        .send()
        .await
        .unwrap()
        .status(),
        404
    );

    // 5 (M5-P2-15 + M5-D11): Once the previously missing title exists locally in lib_b,
    // its obsolete virtual item ID MUST return 404 even for unrestricted admin.
    let _local_now = insert_movie_with_tmdb(
        &pool,
        lib_b,
        &format!("AuthzNowLocal_{suffix}"),
        &tmdb_missing.to_string(),
        None,
        2024,
        &format!("{suffix}_nowlocal"),
    )
    .await;
    assert_eq!(
        app.get_auth(
            &format!("/Users/{admin_id}/Items/{virtual_col_item_id}"),
            &admin_token
        )
        .send()
        .await
        .unwrap()
        .status(),
        404,
        "obsolete virtual item ID must return 404 once matched locally"
    );
    assert_eq!(
        app.get_auth(
            &format!("/Items/{virtual_col_item_id}/Images/Primary"),
            &admin_token
        )
        .send()
        .await
        .unwrap()
        .status(),
        404,
        "obsolete virtual item image must return 404 once matched locally"
    );

    // Cleanup
    app.state.runtime_config.write().await.http_proxy = None;
    for id in [&vlib_list_id, &col_list_id] {
        let _ = app
            .delete_auth(
                &format!("/Linlang/ExternalLists/{id}?DeleteTarget=true"),
                &admin_token,
            )
            .send()
            .await;
    }
    for lib in [lib_a, lib_b] {
        let _ = emby_db::repo::libraries::delete(&pool, lib).await;
    }
    for uid in [admin_id, u_none_id, u_only_a_id, u_with_b_id] {
        let _ = emby_db::repo::users::delete(&pool, uid).await;
    }
    mock_handle.abort();
}

/// Test 7 (Critical #3, Important #4, #5, #6): Scoped `/Years`, `/Genres`,
/// `/Studios`, `/Items/Prefixes`, `/Users/{id}/Suggestions`, `/Shows/NextUp`,
/// `SortBy` & static filters, accurate TV `Series` `IsPlayed=true/false` from
/// child episodes, and `/Linlang/VirtualLibraries` mutation guard for external-list
/// virtual libraries.
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn external_list_discovery_endpoints_sorting_filters_series_played_and_vlib_guard() {
    let app = TestApp::spawn().await;
    app.state.runtime_config.write().await.tmdb_api_key = None;
    let pool = test_pool().await;
    let suffix = &Uuid::new_v4().simple().to_string()[..8];

    let (admin_id, admin_token, _) = app
        .create_and_login_user(&pool, &format!("el_disc_admin_{suffix}"), true)
        .await;
    let movie_lib = insert_test_library(&pool, &format!("ElDiscMov_{suffix}"), "movies").await;
    let tv_lib = insert_test_library(&pool, &format!("ElDiscTv_{suffix}"), "tvshows").await;

    let tmdb_old = unique_tmdb_id();
    let tmdb_new = unique_tmdb_id();
    let tmdb_unrelated = unique_tmdb_id();
    let tmdb_missing = unique_tmdb_id();
    let tmdb_show = unique_tmdb_id();
    let tmdb_unrelated_show = unique_tmdb_id();

    let mut m_old = empty_media_insert(format!("AlphaOld_{suffix}"), "Movie", movie_lib);
    m_old.path = Some(format!("/media/el_disc_{suffix}/old.mkv"));
    m_old.production_year = Some(1999);
    m_old.community_rating = Some(9.2);
    m_old.extra_data = json!({"CriticRating": "31"});
    m_old.run_time_ticks = Some(72_000_000_000);
    m_old.width = Some(1920);
    m_old.container = Some("matroska".into());
    m_old.genres = json!(["Drama"]);
    m_old.studios = json!(["ChartStudioA"]);
    m_old.provider_ids = json!({ "Tmdb": tmdb_old.to_string() });
    let old_id = emby_db::repo::items::insert(&pool, &m_old).await.unwrap();

    let mut m_new = empty_media_insert(format!("BetaNew_{suffix}"), "Movie", movie_lib);
    m_new.path = Some(format!("/media/el_disc_{suffix}/new.mkv"));
    m_new.production_year = Some(2024);
    m_new.community_rating = Some(7.8);
    m_new.extra_data = json!({"CriticRating": 92});
    m_new.run_time_ticks = Some(60_000_000_000);
    m_new.width = Some(3840);
    m_new.container = Some("mov,mp4".into());
    m_new.genres = json!(["Sci-Fi"]);
    m_new.studios = json!(["ChartStudioB"]);
    m_new.provider_ids = json!({ "Tmdb": tmdb_new.to_string() });
    let new_id = emby_db::repo::items::insert(&pool, &m_new).await.unwrap();

    // Unrelated local movie in the SAME physical library (must NOT leak into /Years, /Genres, /Suggestions!)
    let mut m_unrel = empty_media_insert(format!("ZetaUnrelated_{suffix}"), "Movie", movie_lib);
    m_unrel.path = Some(format!("/media/el_disc_{suffix}/unrel.mkv"));
    m_unrel.production_year = Some(1985);
    m_unrel.community_rating = Some(9.9);
    m_unrel.genres = json!(["Western"]);
    m_unrel.studios = json!(["UnrelatedStudioZ"]);
    m_unrel.provider_ids = json!({ "Tmdb": tmdb_unrelated.to_string() });
    let unrel_id = emby_db::repo::items::insert(&pool, &m_unrel).await.unwrap();

    // Chart TV Series (2 episodes) + Unrelated TV Series (2 episodes)
    let (chart_show_id, chart_eps) = insert_test_series_and_episodes(
        &pool,
        tv_lib,
        &format!("GammaChartShow_{suffix}"),
        tmdb_show,
        45 * 600_000_000,
        &[(1, 1, "Ep 1"), (1, 2, "Ep 2")],
    )
    .await;
    sqlx::query("UPDATE media_entities SET production_year = 2021 WHERE primary_version_id = $1")
        .bind(chart_show_id)
        .execute(&pool)
        .await
        .unwrap();

    let (_unrel_show_id, unrel_eps) = insert_test_series_and_episodes(
        &pool,
        tv_lib,
        &format!("OmegaOtherShow_{suffix}"),
        tmdb_unrelated_show,
        45 * 600_000_000,
        &[(1, 1, "Other Ep 1"), (1, 2, "Other Ep 2")],
    )
    .await;

    let payload = json!([
        {
            "id": tmdb_new,
            "tmdb_id": tmdb_new,
            "rank": 1,
            "title": format!("BetaNew_{suffix}"),
            "mediatype": "movie",
            "release_year": 2024,
            "rating": 7.8,
            "genres": ["Sci-Fi"]
        },
        {
            "id": tmdb_missing,
            "tmdb_id": tmdb_missing,
            "rank": 2,
            "title": format!("DeltaMissing_{suffix}"),
            "mediatype": "movie",
            "release_year": 2015,
            "rating": 8.4,
            "genres": ["Action"]
        },
        {
            "id": tmdb_old,
            "tmdb_id": tmdb_old,
            "rank": 3,
            "title": format!("AlphaOld_{suffix}"),
            "mediatype": "movie",
            "release_year": 1999,
            "rating": 9.2,
            "genres": ["Drama"]
        },
        {
            "id": tmdb_show,
            "tmdb_id": tmdb_show,
            "rank": 4,
            "title": format!("GammaChartShow_{suffix}"),
            "mediatype": "show",
            "release_year": 2021,
            "rating": 8.6
        }
    ]);
    let mock_router = Router::new().route(
        "/lists/mock/disc/json",
        get(move || {
            let body = payload.clone();
            async move { Json(body) }
        }),
    );
    let (mock_origin, mock_handle) = spawn_mock_router(mock_router).await;
    app.state.runtime_config.write().await.http_proxy = Some(mock_origin.clone());

    let created: Value = app
        .post_auth("/Linlang/ExternalLists", &admin_token)
        .json(&json!({
            "Name": format!("DiscChart_{suffix}"),
            "Provider": "mdblist",
            "SourceUrl": "http://mdblist.example.test/lists/mock/disc/json",
            "OutputMode": "virtual_library",
            "ShowMissingItems": true,
            "CollectionType": "mixed",
            "SourceLibraryIds": [movie_lib.to_string(), tv_lib.to_string()],
            "SyncNow": false
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let list_id = created["Id"].as_str().unwrap().to_owned();
    let ext_vlib_id = created["TargetLibraryId"].as_str().unwrap().to_owned();
    assert_eq!(
        app.post_auth(
            &format!("/Linlang/ExternalLists/{list_id}/Sync"),
            &admin_token
        )
        .send()
        .await
        .unwrap()
        .status(),
        200
    );

    // Missing titles occupy their own rank between local titles, even on
    // single-item pages. Count-only requests include those ranks too.
    let chart_page = async |start: usize, limit: usize| {
        let page: Value = app
            .get_auth(
                &format!(
                    "/Users/{admin_id}/Items?ParentId={ext_vlib_id}&Recursive=true&StartIndex={start}&Limit={limit}"
                ),
                &admin_token,
            )
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(page["TotalRecordCount"], 4, "{page}");
        assert_eq!(page["Items"].as_array().unwrap().len(), limit);
        page
    };
    assert_eq!(chart_page(0, 0).await["Items"], json!([]));
    let missing = chart_page(1, 1).await;
    assert_eq!(
        missing["Items"][0]["Name"],
        format!("DeltaMissing_{suffix}")
    );
    assert_eq!(missing["Items"][0]["LocationType"], "Virtual");
    assert_eq!(chart_page(2, 1).await["Items"][0]["Id"], old_id.to_string());

    // Select on content state before slicing. The selected row must still
    // honor the requested payload and carry the same user's favorite.
    emby_db::repo::playstate::set_favorite(&pool, admin_id, old_id, true)
        .await
        .unwrap();
    for (params, total) in [
        ("IsFavorite=true", 1),
        ("SortBy=IsFavorite&SortOrder=Descending", 4),
        ("Genres=Drama&SortBy=PlayCount", 1),
    ] {
        let page: Value = app
            .get_auth(
                &format!(
                    "/Users/{admin_id}/Items?ParentId={ext_vlib_id}&Recursive=true&Limit=1&EnableImages=false&Fields=ProviderIds&{params}"
                ),
                &admin_token,
            )
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(page["TotalRecordCount"], total, "{page}");
        let movie = &page["Items"][0];
        assert_eq!(movie["Id"], old_id.to_string());
        assert_eq!(movie["UserData"]["IsFavorite"], true);
        assert_eq!(movie["ProviderIds"]["Tmdb"], tmdb_old.to_string());
        assert!(movie.get("ImageTags").is_none());
    }

    // M5-NEW-3: Extended item filters must evaluate accurately on external charts
    // (authoritative SQL on local entries + fail-closed semantics on virtual entries).
    let by_local_provider: Value = app
        .get_auth(
            &format!(
                "/Users/{admin_id}/Items?ParentId={ext_vlib_id}&Recursive=true&AnyProviderIdEquals=Tmdb.{tmdb_old}"
            ),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(by_local_provider["TotalRecordCount"], 1);
    assert_eq!(by_local_provider["Items"][0]["Id"], old_id.to_string());

    let by_virtual_provider: Value = app
        .get_auth(
            &format!(
                "/Users/{admin_id}/Items?ParentId={ext_vlib_id}&Recursive=true&AnyProviderIdEquals=Tmdb.{tmdb_missing}"
            ),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(by_virtual_provider["TotalRecordCount"], 1);
    assert_eq!(by_virtual_provider["Items"][0]["LocationType"], "Virtual");

    let only_4k: Value = app
        .get_auth(
            &format!("/Users/{admin_id}/Items?ParentId={ext_vlib_id}&Recursive=true&Is4K=true"),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(only_4k["TotalRecordCount"], 1);
    assert_eq!(only_4k["Items"][0]["Id"], new_id.to_string());

    let hd_mkv: Value = app
        .get_auth(
            &format!(
                "/Users/{admin_id}/Items?ParentId={ext_vlib_id}&Recursive=true&IsHD=true&Containers=mkv"
            ),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(hd_mkv["TotalRecordCount"], 1);
    assert_eq!(hd_mkv["Items"][0]["Id"], old_id.to_string());

    let require_tvdb: Value = app
        .get_auth(
            &format!(
                "/Users/{admin_id}/Items?ParentId={ext_vlib_id}&Recursive=true&HasTvdbId=true"
            ),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(require_tvdb["TotalRecordCount"], 0);

    // 1. /Years, /Genres, /Studios, /Items/Prefixes scoped strictly to matched local items
    let years: Value = app
        .get_auth(&format!("/Years?ParentId={ext_vlib_id}"), &admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let year_names: Vec<&str> = years["Items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|it| it["Name"].as_str().unwrap())
        .collect();
    assert!(year_names.contains(&"1999"), "years={year_names:?}");
    assert!(year_names.contains(&"2024"), "years={year_names:?}");
    assert!(
        !year_names.contains(&"1985"),
        "unrelated local movie year must not appear in /Years: {year_names:?}"
    );

    let genres: Value = app
        .get_auth(&format!("/Genres?ParentId={ext_vlib_id}"), &admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let genre_names: Vec<&str> = genres["Items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|it| it["Name"].as_str().unwrap())
        .collect();
    assert!(genre_names.contains(&"Drama"));
    assert!(genre_names.contains(&"Sci-Fi"));
    assert!(!genre_names.contains(&"Western"));

    let studios: Value = app
        .get_auth(&format!("/Studios?ParentId={ext_vlib_id}"), &admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let studio_names: Vec<&str> = studios["Items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|it| it["Name"].as_str().unwrap())
        .collect();
    assert!(studio_names.contains(&"ChartStudioA"));
    assert!(studio_names.contains(&"ChartStudioB"));
    assert!(!studio_names.contains(&"UnrelatedStudioZ"));

    let prefixes: Value = app
        .get_auth(
            &format!("/Items/Prefixes?ParentId={ext_vlib_id}"),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let prefix_vals: Vec<&str> = prefixes
        .as_array()
        .unwrap()
        .iter()
        .map(|it| it["Name"].as_str().unwrap())
        .collect();
    assert!(prefix_vals.contains(&"A"));
    assert!(prefix_vals.contains(&"B"));
    assert!(!prefix_vals.contains(&"Z"));

    // 2. /Users/{id}/Suggestions?ParentId={ext_vlib} returns matched local chart items only
    let suggestions: Value = app
        .get_auth(
            &format!("/Users/{admin_id}/Suggestions?ParentId={ext_vlib_id}"),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let sug_ids: Vec<&str> = suggestions["Items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|it| it["Id"].as_str().unwrap())
        .collect();
    assert!(sug_ids.contains(&old_id.to_string().as_str()));
    assert!(sug_ids.contains(&new_id.to_string().as_str()));
    assert!(
        !sug_ids.contains(&unrel_id.to_string().as_str()),
        "unrelated local movie must not appear in external list Suggestions: {sug_ids:?}"
    );
    assert!(
        suggestions["Items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|it| it.get("LocationType").and_then(Value::as_str) != Some("Virtual")),
        "Suggestions should only return local playable items"
    );

    // 3. /Shows/NextUp?ParentId={ext_vlib} returns NextUp ONLY for ChartShow
    assert_eq!(
        app.post_auth(
            &format!("/Users/{admin_id}/PlayedItems/{}", chart_eps[0]),
            &admin_token
        )
        .send()
        .await
        .unwrap()
        .status(),
        200
    );
    assert_eq!(
        app.post_auth(
            &format!("/Users/{admin_id}/PlayedItems/{}", unrel_eps[0]),
            &admin_token
        )
        .send()
        .await
        .unwrap()
        .status(),
        200
    );
    let next_up: Value = app
        .get_auth(
            &format!("/Shows/NextUp?UserId={admin_id}&ParentId={ext_vlib_id}"),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let next_up_ids: Vec<&str> = next_up["Items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|it| it["Id"].as_str().unwrap())
        .collect();
    assert_eq!(next_up_ids, vec![chart_eps[1].to_string()]);

    // 4. SortBy & Static Filters on external list browse
    let sorted_year: Value = app
        .get_auth(
            &format!(
                "/Users/{admin_id}/Items?ParentId={ext_vlib_id}&Recursive=true&SortBy=ProductionYear&SortOrder=Ascending"
            ),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let sorted_names: Vec<&str> = sorted_year["Items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|it| it["Name"].as_str().unwrap())
        .collect();
    assert_eq!(
        sorted_names,
        vec![
            format!("AlphaOld_{suffix}"),
            format!("DeltaMissing_{suffix}"),
            format!("GammaChartShow_{suffix}"),
            format!("BetaNew_{suffix}"),
        ]
    );

    let by_genre: Value = app
        .get_auth(
            &format!("/Users/{admin_id}/Items?ParentId={ext_vlib_id}&Recursive=true&Genres=Sci-Fi"),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(by_genre["TotalRecordCount"], 1);
    assert_eq!(by_genre["Items"][0]["Id"], new_id.to_string());

    let by_rating: Value = app
        .get_auth(
            &format!(
                "/Users/{admin_id}/Items?ParentId={ext_vlib_id}&Recursive=true&MinCommunityRating=9.0"
            ),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(by_rating["TotalRecordCount"], 1);
    assert_eq!(by_rating["Items"][0]["Id"], old_id.to_string());

    let by_prefix: Value = app
        .get_auth(
            &format!(
                "/Users/{admin_id}/Items?ParentId={ext_vlib_id}&Recursive=true&NameStartsWith=BetaNew"
            ),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(by_prefix["TotalRecordCount"], 1);
    assert_eq!(by_prefix["Items"][0]["Id"], new_id.to_string());

    let by_ids: Value = app
        .get_auth(
            &format!("/Users/{admin_id}/Items?ParentId={ext_vlib_id}&Recursive=true&Ids={new_id}"),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(by_ids["TotalRecordCount"], 1);
    assert_eq!(by_ids["Items"][0]["Id"], new_id.to_string());

    // 5. Series IsPlayed=true/false derived from child episodes (currently 1 of 2 watched)
    let played_partial: Value = app
        .get_auth(
            &format!(
                "/Users/{admin_id}/Items?ParentId={ext_vlib_id}&Recursive=true&IncludeItemTypes=Series&IsPlayed=true"
            ),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        played_partial["TotalRecordCount"], 0,
        "partially watched Series must NOT match IsPlayed=true"
    );
    let unplayed_partial: Value = app
        .get_auth(
            &format!(
                "/Users/{admin_id}/Items?ParentId={ext_vlib_id}&Recursive=true&IncludeItemTypes=Series&IsPlayed=false"
            ),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(unplayed_partial["TotalRecordCount"], 1);
    assert_eq!(
        unplayed_partial["Items"][0]["Id"],
        chart_show_id.to_string()
    );

    // Now mark episode 2 played -> Series is fully watched!
    assert_eq!(
        app.post_auth(
            &format!("/Users/{admin_id}/PlayedItems/{}", chart_eps[1]),
            &admin_token
        )
        .send()
        .await
        .unwrap()
        .status(),
        200
    );
    let played_all: Value = app
        .get_auth(
            &format!(
                "/Users/{admin_id}/Items?ParentId={ext_vlib_id}&Recursive=true&IncludeItemTypes=Series&IsPlayed=true"
            ),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(played_all["TotalRecordCount"], 1);
    assert_eq!(played_all["Items"][0]["Id"], chart_show_id.to_string());

    // These keys disagree with rank order. Resolve them before taking the
    // first page and keep the series' averaged runtime through hydration.
    for (params, expected) in [
        ("SortBy=IsPlayed", chart_show_id),
        ("SortBy=CriticRating&Fields=CriticRating", old_id),
        (
            &format!("SortBy=Runtime&SearchTerm={suffix}"),
            chart_show_id,
        ),
    ] {
        let page: Value = app
            .get_auth(
                &format!(
                    "/Users/{admin_id}/Items?ParentId={ext_vlib_id}&Recursive=true&Limit=1&SortOrder=Ascending&{params}"
                ),
                &admin_token,
            )
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            page["Items"][0]["Id"],
            expected.to_string(),
            "{params} {page}"
        );
        if params.starts_with("SortBy=Runtime") {
            assert_eq!(page["Items"][0]["RunTimeTicks"], 45 * 600_000_000_i64);
        }
    }

    let unplayed_all: Value = app
        .get_auth(
            &format!(
                "/Users/{admin_id}/Items?ParentId={ext_vlib_id}&Recursive=true&IncludeItemTypes=Series&IsPlayed=false"
            ),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(unplayed_all["TotalRecordCount"], 0);

    // 6. /Linlang/VirtualLibraries rejects creating or mutating external_list virtual libraries (400)
    assert_eq!(
        app.post_auth("/Linlang/VirtualLibraries", &admin_token)
            .json(&json!({
                "Name": format!("DirectExt_{suffix}"),
                "CollectionType": "movies",
                "Config": { "Mode": "external_list", "ExternalListId": list_id }
            }))
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    assert_eq!(
        put_auth(
            &app,
            &format!("/Linlang/VirtualLibraries/{ext_vlib_id}"),
            &admin_token
        )
        .json(&json!({
            "Name": format!("MutatedExt_{suffix}"),
            "CollectionType": "movies",
            "Config": { "Mode": "rules" }
        }))
        .send()
        .await
        .unwrap()
        .status(),
        400
    );

    // Cleanup
    app.state.runtime_config.write().await.http_proxy = None;
    let _ = app
        .delete_auth(
            &format!("/Linlang/ExternalLists/{list_id}?DeleteTarget=true"),
            &admin_token,
        )
        .send()
        .await;
    for lib in [movie_lib, tv_lib] {
        let _ = emby_db::repo::libraries::delete(&pool, lib).await;
    }
    let _ = emby_db::repo::users::delete(&pool, admin_id).await;
    mock_handle.abort();
}

#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn external_list_trakt_provider_and_adopt_existing_collection() {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = &Uuid::new_v4().simple().to_string()[..8];

    let (admin_id, admin_token, _) = app
        .create_and_login_user(&pool, &format!("el_trakt_adm_{suffix}"), true)
        .await;
    let movie_lib = insert_test_library(&pool, &format!("ElTraktLib_{suffix}"), "movies").await;

    let tmdb_1 = unique_tmdb_id();
    let tmdb_2 = unique_tmdb_id();
    let m1_id = insert_movie_with_tmdb(
        &pool,
        movie_lib,
        &format!("TraktSciFi_1_{suffix}"),
        &tmdb_1.to_string(),
        None,
        2023,
        suffix,
    )
    .await;
    let m2_id = insert_movie_with_tmdb(
        &pool,
        movie_lib,
        &format!("TraktSciFi_2_{suffix}"),
        &tmdb_2.to_string(),
        None,
        2024,
        suffix,
    )
    .await;

    // Pre-existing imported static collection to adopt in-place
    let pre_col_id = emby_db::repo::collections::insert_with_items(
        &pool,
        &format!("漫威静态导入_{suffix}"),
        None,
        &[m1_id],
        false,
    )
    .await
    .unwrap();

    let trakt_items = json!([
        {
            "rank": 1,
            "type": "movie",
            "movie": {
                "title": "SciFi Two",
                "year": 2024,
                "rating": 8.7,
                "overview": "Second movie ranked first on Trakt.",
                "ids": { "trakt": 1002, "tmdb": tmdb_2, "imdb": "tt7654321" }
            }
        },
        {
            "rank": 2,
            "type": "movie",
            "movie": {
                "title": "SciFi One",
                "year": 2023,
                "rating": 8.3,
                "overview": "First movie ranked second on Trakt.",
                "ids": { "trakt": 1001, "tmdb": tmdb_1, "imdb": "tt1234567" }
            }
        }
    ]);
    let shrink = Arc::new(AtomicBool::new(false));
    let shrink_on_second_page = shrink.clone();
    let mock_router = Router::new().route(
        "/users/alex/lists/top-scifi/items",
        // The upstream server may use a smaller page size than requested.
        get(
            move |headers: axum::http::HeaderMap,
                  axum::extract::Query(query): axum::extract::Query<
                std::collections::HashMap<String, String>,
            >| {
                assert_eq!(headers["trakt-api-key"], "test-trakt-client-id");
                let page = query["page"].parse::<usize>().unwrap();
                let (count, body) = if page == 2 && shrink_on_second_page.load(Ordering::SeqCst) {
                    ("1", json!([]))
                } else {
                    ("2", json!([trakt_items[page - 1]]))
                };
                async move { ([("X-Pagination-Page-Count", count)], Json(body)) }
            },
        ),
    );
    let (mock_origin, mock_handle) = spawn_mock_router(mock_router).await;
    // Route public `http://api.trakt.tv` through the local test HTTP proxy
    // instead of relying on any loopback SSRF bypass in production code.
    app.state.runtime_config.write().await.http_proxy = Some(mock_origin);
    emby_db::repo::settings::set(&pool, "trakt_api_base", "http://api.trakt.tv")
        .await
        .unwrap();
    emby_db::repo::settings::set(&pool, "trakt_client_id", "test-trakt-client-id")
        .await
        .unwrap();

    // Presets must expose trakt_list entries
    let presets: Value = app
        .get_auth("/Linlang/ExternalLists/Presets", &admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        presets["Items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["Provider"].as_str() == Some("trakt_list")),
        "ExternalLists/Presets must expose trakt_list presets"
    );

    let create_resp = app
        .post_auth("/Linlang/ExternalLists", &admin_token)
        .json(&json!({
            "Name": format!("Trakt接管合集_{suffix}"),
            "Provider": "trakt_list",
            "SourceUrl": "https://trakt.tv/users/alex/lists/top-scifi?sort=rank,asc",
            "OutputMode": "collection",
            "AdoptCollectionId": pre_col_id.to_string(),
            "Overview": "由 Trakt 公开榜单原地接管的合集",
            "CollectionType": "movies",
            "SourceLibraryIds": [movie_lib.to_string()],
            "ShowMissingItems": true,
            "SyncNow": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(create_resp.status(), 200);
    let created: Value = create_resp.json().await.unwrap();
    let list_id = created["Id"].as_str().unwrap().to_owned();
    assert_eq!(created["Provider"], "trakt_list");
    assert_eq!(created["TargetCollectionId"], pre_col_id.to_string());
    assert_eq!(created["Overview"], "由 Trakt 公开榜单原地接管的合集");
    assert!(created["LastSyncedAt"].is_null());
    let delete = app
        .delete_auth(&format!("/Items/{pre_col_id}"), &admin_token)
        .send()
        .await
        .unwrap();
    assert_eq!(delete.status(), 409);

    // The list owns the collection immediately, but has no upstream snapshot yet.
    let children_url = format!("/Users/{admin_id}/Items?ParentId={pre_col_id}");
    let pending = app
        .get_auth(&children_url, &admin_token)
        .send()
        .await
        .unwrap();
    assert_eq!(pending.status(), 200);
    let pending: Value = pending.json().await.unwrap();
    assert_eq!(pending["TotalRecordCount"], 1);
    assert_eq!(pending["Items"][0]["Id"], m1_id.to_string());

    let sync = app
        .post_auth(
            &format!("/Linlang/ExternalLists/{list_id}/Sync"),
            &admin_token,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(sync.status(), 200);
    let synced: Value = sync.json().await.unwrap();
    assert_eq!(synced["TotalEntries"], 2);
    assert_eq!(synced["MatchedEntries"], 2);

    // Page two now contradicts the first response. Do not replace the
    // adopted collection with a partially fetched first page.
    shrink.store(true, Ordering::SeqCst);
    let failed = app
        .post_auth(
            &format!("/Linlang/ExternalLists/{list_id}/Sync"),
            &admin_token,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(failed.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(
        emby_db::repo::items::query_ordered_version_ids(
            &pool,
            &emby_db::repo::items::ItemQuery {
                collection_id: Some(pre_col_id),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
        [m2_id, m1_id]
    );

    let col_children: Value = app
        .get_auth(&children_url, &admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let child_ids: Vec<&str> = col_children["Items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|it| it["Id"].as_str().unwrap())
        .collect();
    assert_eq!(child_ids, vec![m2_id.to_string(), m1_id.to_string()]);

    // Production Trakt sync must reject loopback trakt_api_base (no SSRF bypass)
    // and pause automatic retries on that permanent configuration failure.
    emby_db::repo::settings::set(&pool, "trakt_api_base", "http://127.0.0.1:9")
        .await
        .unwrap();
    let loopback_failed = app
        .post_auth(
            &format!("/Linlang/ExternalLists/{list_id}/Sync"),
            &admin_token,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(loopback_failed.status(), StatusCode::BAD_REQUEST);
    let list_id_num: i64 = list_id.parse().unwrap();
    let failed_row = emby_db::repo::external_lists::get_by_id(&pool, list_id_num)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(failed_row.last_sync_status, "error");
    assert!(emby_db::repo::external_lists::is_permanent_sync_error(
        &failed_row
    ));
    assert!(
        !emby_db::repo::external_lists::due_ids(
            &pool,
            chrono::Utc::now() + chrono::Duration::hours(48),
        )
        .await
        .unwrap()
        .contains(&list_id_num),
        "permanent sync error must stop automatic hourly retries in due_ids"
    );

    // Cleanup
    app.state.runtime_config.write().await.http_proxy = None;
    let _ = emby_db::repo::settings::set(&pool, "trakt_api_base", "").await;
    let _ = emby_db::repo::settings::set(&pool, "trakt_client_id", "").await;
    let _ = app
        .delete_auth(
            &format!("/Linlang/ExternalLists/{list_id}?DeleteTarget=true"),
            &admin_token,
        )
        .send()
        .await;
    let _ = emby_db::repo::libraries::delete(&pool, movie_lib).await;
    let _ = emby_db::repo::users::delete(&pool, admin_id).await;
    mock_handle.abort();
}
