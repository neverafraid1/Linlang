//! End-to-end PostgreSQL 19 integration tests for Emby Full One-Click Migration.

use axum::{
    Json, Router,
    extract::{Path as AxumPath, Query, State},
    http::StatusCode,
    response::IntoResponse,
    routing::get,
};
use chrono::{Duration as ChronoDuration, Local, Utc};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicI32, Ordering},
};
use std::time::Duration;
use uuid::Uuid;

use crate::common::{
    TestApp, content_for_alias, emby_auth_header, seed_deferred_content, test_pool,
    unique_tmdb_id as unique_tmdb,
};

async fn create_and_login_admin(
    app: &TestApp,
    pool: &emby_db::PgPool,
    name: &str,
) -> (Uuid, String) {
    let (uid, token, _) = app.create_and_login_user(pool, name, true).await;
    (uid, token)
}

async fn wait_for_job_done(app: &TestApp, token: &str, job_id: &str) -> Value {
    assert!(
        app.state
            .jobs
            .wait_for_active_jobs(Duration::from_secs(30))
            .await,
        "Emby migration job {job_id} did not drain"
    );
    let jobs: Vec<Value> = app
        .get_auth("/Linlang/Import/Emby", token)
        .send()
        .await
        .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
        .error_for_status()
        .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
        .json()
        .await
        .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
    let job = jobs
        .into_iter()
        .find(|j| j["Id"] == job_id)
        .unwrap_or_else(|| panic!("missing import job"));
    assert!(
        matches!(
            job["State"].as_str(),
            Some("Completed" | "Failed" | "Cancelled")
        ),
        "{job}"
    );
    job
}

#[derive(Clone)]
struct MockEmbyState {
    server_id: String,
    movie_dir: String,
    tv_dir: String,
    movie_tmdb: String,
    series_tmdb: String,
    deferred_movie_tmdb: String,
    source_admin_id: String,
    source_admin_name: String,
    source_guest_id: String,
    source_guest_name: String,
    has_playback_reporting: Arc<AtomicBool>,
    history_duration_secs: Arc<AtomicI32>,
    fail_playlist_items: Arc<AtomicBool>,
    include_unresolved_playlist_item: Arc<AtomicBool>,
    seen_userdata_fields: Arc<std::sync::Mutex<Vec<String>>>,
}

async fn spawn_mock_emby(state: MockEmbyState) -> String {
    let app = Router::new()
        .route(
            "/System/Info",
            get(|State(st): State<MockEmbyState>| async move {
                Json(json!({
                    "ServerName": "MockEmby",
                    "Version": "4.9.1.0",
                    "Id": st.server_id,
                }))
            }),
        )
        .route(
            "/Library/VirtualFolders",
            get(|State(st): State<MockEmbyState>| async move {
                Json(json!([
                    {
                        "Id": "lib-movies",
                        "Guid": "guid-movies",
                        "ItemId": "lib-movies",
                        "Name": "MockMovies",
                        "CollectionType": "movies",
                        "Locations": [st.movie_dir],
                        "LibraryOptions": {}
                    },
                    {
                        "Id": "lib-tv",
                        "Guid": "guid-tv",
                        "ItemId": "lib-tv",
                        "Name": "MockTV",
                        "CollectionType": "tvshows",
                        "Locations": [st.tv_dir],
                        "LibraryOptions": {}
                    },
                    {
                        "Id": "lib-boxsets",
                        "Guid": "guid-boxsets",
                        "ItemId": "lib-boxsets",
                        "Name": "MockCollections",
                        "CollectionType": "boxsets",
                        "Locations": [],
                        "LibraryOptions": {}
                    }
                ]))
            }),
        )
        .route(
            "/Users/Query",
            get(|State(st): State<MockEmbyState>| async move {
                Json(json!({
                    "Items": [
                        {
                            "Id": st.source_admin_id,
                            "Name": st.source_admin_name,
                            "HasPassword": true,
                            "Policy": { "IsAdministrator": true, "EnableAllFolders": true },
                            "Configuration": {}
                        },
                        {
                            "Id": st.source_guest_id,
                            "Name": st.source_guest_name,
                            "HasPassword": true,
                            "Policy": {
                                "IsAdministrator": false,
                                "EnableAllFolders": false,
                                "EnabledFolders": ["guid-movies"],
                                "BlockedMediaFolders": ["guid-tv", "CustomBlockedName"]
                            },
                            "Configuration": {}
                        }
                    ],
                    "TotalRecordCount": 2
                }))
            }),
        )
        .route(
            "/Items",
            get(
                |State(st): State<MockEmbyState>, Query(q): Query<HashMap<String, String>>| async move {
                    if let Some(ids) = q.get("Ids") {
                        let mut out = Vec::new();
                        for id in ids.split(',') {
                            if id == "src-series-1" {
                                out.push(json!({
                                    "Id": "src-series-1",
                                    "Type": "Series",
                                    "ProviderIds": { "Tmdb": st.series_tmdb }
                                }));
                            }
                        }
                        return Json(json!({ "Items": out, "TotalRecordCount": out.len() }));
                    }
                    let parent_id = q.get("ParentId").map(String::as_str).unwrap_or("");
                    let include_types = q.get("IncludeItemTypes").map(String::as_str).unwrap_or("");
                    if parent_id == "lib-movies" {
                        if include_types.contains("Movie") {
                            let items = vec![
                                json!({
                                    "Id": "src-movie-v1",
                                    "Name": "MigMovie",
                                    "Type": "Movie",
                                    "Path": format!("{}/MigMovie/MigMovie.1080p.mkv", st.movie_dir),
                                    "ProductionYear": 2024,
                                    "RunTimeTicks": 72_000_000_000i64,
                                    "ProviderIds": { "Tmdb": st.movie_tmdb }
                                }),
                                json!({
                                    "Id": "src-movie-v2",
                                    "Name": "MigMovie",
                                    "Type": "Movie",
                                    "Path": format!("{}/MigMovie/MigMovie.4K.mkv", st.movie_dir),
                                    "ProductionYear": 2024,
                                    "RunTimeTicks": 72_000_000_000i64,
                                    "ProviderIds": { "Tmdb": st.movie_tmdb }
                                }),
                            ];
                            return Json(json!({ "Items": items, "TotalRecordCount": 2 }));
                        }
                        return Json(json!({ "Items": [], "TotalRecordCount": 0 }));
                    }
                    if parent_id == "lib-tv" {
                        if include_types.contains("Episode") {
                            let items = vec![
                                json!({
                                    "Id": "src-ep-s0e1",
                                    "Name": "Special Pilot",
                                    "Type": "Episode",
                                    "SeriesId": "src-series-1",
                                    "SeriesName": "MigShow",
                                    "ParentId": "src-season-0",
                                    "ParentIndexNumber": 0,
                                    "IndexNumber": 1,
                                    "Path": format!("{}/MigShow/Season 00/MigShow.S00E01.mkv", st.tv_dir),
                                    "RunTimeTicks": 24_000_000_000i64,
                                    "ProviderIds": {}
                                }),
                                json!({
                                    "Id": "src-ep-s1e1",
                                    "Name": "Episode One",
                                    "Type": "Episode",
                                    "SeriesId": "src-series-1",
                                    "SeriesName": "MigShow",
                                    "ParentId": "src-season-1",
                                    "ParentIndexNumber": 1,
                                    "IndexNumber": 1,
                                    "Path": format!("{}/MigShow/Season 01/MigShow.S01E01.mkv", st.tv_dir),
                                    "RunTimeTicks": 30_000_000_000i64,
                                    "ProviderIds": {}
                                }),
                            ];
                            return Json(json!({ "Items": items, "TotalRecordCount": 2 }));
                        }
                        if include_types.contains("Series") {
                            let items = vec![
                                json!({
                                    "Id": "src-series-1",
                                    "Name": "MigShow",
                                    "Type": "Series",
                                    "ProviderIds": { "Tmdb": st.series_tmdb }
                                }),
                                json!({
                                    "Id": "src-season-0",
                                    "Name": "Specials",
                                    "Type": "Season",
                                    "SeriesId": "src-series-1",
                                    "IndexNumber": 0,
                                    "ProviderIds": {}
                                }),
                                json!({
                                    "Id": "src-season-1",
                                    "Name": "Season 1",
                                    "Type": "Season",
                                    "SeriesId": "src-series-1",
                                    "IndexNumber": 1,
                                    "ProviderIds": {}
                                }),
                            ];
                            return Json(json!({ "Items": items, "TotalRecordCount": 3 }));
                        }
                    }
                    if parent_id == "lib-boxsets" {
                        return Json(json!({
                            "Items": [{
                                "Id": "src-boxset-1",
                                "Name": "Mixed Saga Collection",
                                "Type": "BoxSet",
                                "Overview": "Contains both a movie and a series",
                                "ProviderIds": {}
                            }],
                            "TotalRecordCount": 1
                        }));
                    }
                    if parent_id == "src-boxset-1" {
                        return Json(json!({
                            "Items": [
                                {
                                    "Id": "src-movie-v1",
                                    "Type": "Movie",
                                    "Path": format!("{}/MigMovie/MigMovie.1080p.mkv", st.movie_dir),
                                    "ProviderIds": { "Tmdb": st.movie_tmdb }
                                },
                                {
                                    "Id": "src-series-1",
                                    "Type": "Series",
                                    "ProviderIds": { "Tmdb": st.series_tmdb }
                                }
                            ],
                            "TotalRecordCount": 2
                        }));
                    }
                    Json(json!({ "Items": [], "TotalRecordCount": 0 }))
                },
            ),
        )
        .route(
            "/Users/{uid}/Items",
            get(
                |State(st): State<MockEmbyState>,
                 AxumPath(uid): AxumPath<String>,
                 Query(q): Query<HashMap<String, String>>| async move {
                    if let Some(fields) = q.get("Fields") {
                        st.seen_userdata_fields.lock().unwrap_or_else(|err| panic!("fixture operation failed: {err:?}")).push(fields.clone());
                    }
                    let include_types = q.get("IncludeItemTypes").map(String::as_str).unwrap_or("");
                    if include_types == "Playlist" {
                        if uid == st.source_admin_id {
                            return Json(json!({
                                "Items": [
                                    { "Id": "src-pl-video", "Name": "Weekend Watchlist", "Type": "Playlist", "MediaType": "Video" },
                                    { "Id": "src-pl-audio", "Name": "Audio Only Mix", "Type": "Playlist", "MediaType": "Audio" }
                                ],
                                "TotalRecordCount": 2
                            }));
                        }
                        return Json(json!({ "Items": [], "TotalRecordCount": 0 }));
                    }
                    if include_types == "BoxSet" && q.get("IsFavorite").map(String::as_str) == Some("true") {
                        if uid == st.source_admin_id {
                            return Json(json!({
                                "Items": [{ "Id": "src-boxset-1", "Type": "BoxSet" }],
                                "TotalRecordCount": 1
                            }));
                        }
                        return Json(json!({ "Items": [], "TotalRecordCount": 0 }));
                    }

                    let old_ts = (Utc::now() - ChronoDuration::days(30)).to_rfc3339();
                    let recent_ts = (Utc::now() - ChronoDuration::days(2)).to_rfc3339();

                    if q.get("IsPlayed").map(String::as_str) == Some("true") {
                        // Return BOTH physical versions of MigMovie -> tests PG19 batch dedup!
                        // Plus a deferred unscanned movie to test pre-written provider key.
                        return Json(json!({
                            "Items": [
                                {
                                    "Id": "src-movie-v1",
                                    "Type": "Movie",
                                    "Path": format!("{}/MigMovie/MigMovie.1080p.mkv", st.movie_dir),
                                    "ProviderIds": { "Tmdb": st.movie_tmdb },
                                    "UserData": {
                                        "Played": true,
                                        "PlayCount": 2,
                                        "PlaybackPositionTicks": 0,
                                        "IsFavorite": false,
                                        "LastPlayedDate": old_ts
                                    }
                                },
                                {
                                    "Id": "src-movie-v2",
                                    "Type": "Movie",
                                    "Path": format!("{}/MigMovie/MigMovie.4K.mkv", st.movie_dir),
                                    "ProviderIds": { "Tmdb": st.movie_tmdb },
                                    "UserData": {
                                        "Played": true,
                                        "PlayCount": 3,
                                        "PlaybackPositionTicks": 0,
                                        "IsFavorite": true,
                                        "LastPlayedDate": recent_ts
                                    }
                                },
                                {
                                    "Id": "src-deferred-movie",
                                    "Type": "Movie",
                                    "Path": "/unscanned/Deferred.mkv",
                                    "ProviderIds": { "Tmdb": st.deferred_movie_tmdb },
                                    "UserData": {
                                        "Played": true,
                                        "PlayCount": 1,
                                        "PlaybackPositionTicks": 0,
                                        "IsFavorite": true,
                                        "LastPlayedDate": recent_ts
                                    }
                                }
                            ],
                            "TotalRecordCount": 3
                        }));
                    }
                    if q.get("Filters").map(String::as_str) == Some("IsResumable") {
                        return Json(json!({
                            "Items": [{
                                "Id": "src-ep-s0e1",
                                "Type": "Episode",
                                "SeriesId": "src-series-1",
                                "ParentIndexNumber": 0,
                                "IndexNumber": 1,
                                "Path": format!("{}/MigShow/Season 00/MigShow.S00E01.mkv", st.tv_dir),
                                "ProviderIds": {},
                                "UserData": {
                                    "Played": false,
                                    "PlayCount": 0,
                                    "PlaybackPositionTicks": 9_000_000_000i64,
                                    "IsFavorite": false,
                                    "LastPlayedDate": recent_ts
                                }
                            }],
                            "TotalRecordCount": 1
                        }));
                    }
                    if q.get("IsFavorite").map(String::as_str) == Some("true") {
                        return Json(json!({
                            "Items": [{
                                "Id": "src-series-1",
                                "Type": "Series",
                                "ProviderIds": { "Tmdb": st.series_tmdb },
                                "UserData": {
                                    "Played": false,
                                    "PlayCount": 0,
                                    "PlaybackPositionTicks": 0,
                                    "IsFavorite": true
                                }
                            }],
                            "TotalRecordCount": 1
                        }));
                    }
                    Json(json!({ "Items": [], "TotalRecordCount": 0 }))
                },
            ),
        )
        .route(
            "/Playlists/{pid}/Items",
            get(
                |State(st): State<MockEmbyState>,
                 AxumPath(pid): AxumPath<String>,
                 Query(q): Query<HashMap<String, String>>| async move {
                    if st.fail_playlist_items.load(Ordering::Relaxed) {
                        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": "boom"})))
                            .into_response();
                    }
                    let start: usize = q
                        .get("StartIndex")
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0);
                    if pid != "src-pl-video" || start > 0 {
                        return Json(json!({ "Items": [], "TotalRecordCount": 0 })).into_response();
                    }
                    let mut items = vec![
                        json!({
                            "Id": "src-movie-v1",
                            "PlaylistItemId": "pli-1",
                            "Type": "Movie",
                            "Path": format!("{}/MigMovie/MigMovie.1080p.mkv", st.movie_dir),
                            "ProviderIds": { "Tmdb": st.movie_tmdb }
                        }),
                        json!({
                            "Id": "src-ep-s1e1",
                            "PlaylistItemId": "pli-2",
                            "Type": "Episode",
                            "SeriesId": "src-series-1",
                            "ParentIndexNumber": 1,
                            "IndexNumber": 1,
                            "Path": format!("{}/MigShow/Season 01/MigShow.S01E01.mkv", st.tv_dir),
                            "ProviderIds": {}
                        }),
                        // Intentional duplicate movie at end: [Movie, Ep1, Movie]
                        json!({
                            "Id": "src-movie-v1",
                            "PlaylistItemId": "pli-3",
                            "Type": "Movie",
                            "Path": format!("{}/MigMovie/MigMovie.1080p.mkv", st.movie_dir),
                            "ProviderIds": { "Tmdb": st.movie_tmdb }
                        }),
                    ];
                    if st.include_unresolved_playlist_item.load(Ordering::Relaxed) {
                        items.push(json!({
                            "Id": "src-unknown-home-video",
                            "PlaylistItemId": "pli-4",
                            "Type": "Video",
                            "Path": "/unmatched/private.mp4",
                            "ProviderIds": {}
                        }));
                    }
                    let total = items.len();
                    Json(json!({ "Items": items, "TotalRecordCount": total })).into_response()
                },
            ),
        )
        .route(
            "/user_usage_stats/type_filter_list",
            get(|State(st): State<MockEmbyState>| async move {
                if st.has_playback_reporting.load(Ordering::Relaxed) {
                    (StatusCode::OK, Json(json!(["Movie", "Episode"]))).into_response()
                } else {
                    StatusCode::NOT_FOUND.into_response()
                }
            }),
        )
        .route(
            "/user_usage_stats/UserPlaylist",
            get(
                |State(st): State<MockEmbyState>, Query(q): Query<HashMap<String, String>>| async move {
                    if !st.has_playback_reporting.load(Ordering::Relaxed) {
                        return StatusCode::NOT_FOUND.into_response();
                    }
                    let uid = q.get("user_id").cloned().unwrap_or_default();
                    let today = Local::now().format("%Y-%m-%d").to_string();
                    let dur = st.history_duration_secs.load(Ordering::Relaxed);
                    // Include one valid row (numeric item_id matching movie) and one leaked row
                    // belonging to a DIFFERENT user (must be filtered out!).
                    let rows = if uid.eq_ignore_ascii_case(&st.source_admin_id.replace('-', "")) {
                        json!([
                            {
                                "date": today,
                                "time": "20:15:00",
                                "user_id": st.source_admin_id,
                                "item_name": "MigMovie",
                                "item_id": 123456,
                                "item_type": "Movie",
                                "duration": dur.to_string(),
                                "remote_address": "203.0.113.55"
                            },
                            {
                                "date": today,
                                "time": "20:16:00",
                                "user_id": "deadbeefdeadbeefdeadbeefdeadbeef",
                                "item_name": "LeakedOtherUser",
                                "item_id": 999999,
                                "item_type": "Movie",
                                "duration": "300",
                                "remote_address": "198.51.100.1"
                            }
                        ])
                    } else {
                        json!([])
                    };
                    (StatusCode::OK, Json(rows)).into_response()
                },
            ),
        )
        .with_state(state);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
    let addr = listener
        .local_addr()
        .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
    });
    format!("http://{addr}")
}

async fn check_boxset_favorite_batch(pool: &emby_db::PgPool, user: Uuid, server: &str) {
    use emby_db::repo::collections;

    // One legacy false row, one missing relation and one matching ID on another server.
    let ids: Vec<i64> = sqlx::query_scalar(
        "INSERT INTO collections (name, source_server_id, source_item_id)
         VALUES ('Legacy', $1, 'legacy'), ('New', $1, 'new'), ('Elsewhere', $2, 'new')
         RETURNING id",
    )
    .bind(server)
    .bind(Uuid::new_v4().to_string())
    .fetch_all(pool)
    .await
    .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
    sqlx::query("INSERT INTO user_collection_data (user_id, collection_id) VALUES ($1, $2)")
        .bind(user)
        .bind(ids[0])
        .execute(pool)
        .await
        .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
    let batch = ["src-boxset-1", "new", "missing", "legacy", "new"].map(str::to_owned);
    let apply = async || {
        collections::import_favorites(pool, user, server, &batch)
            .await
            .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
    };
    // Simulate a concurrent user deletion. It must still be able to lock the
    // existing child when the new favorite waits for the parent key.
    let mut deletion = pool
        .begin()
        .await
        .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
    let pid: i32 =
        sqlx::query_scalar("SELECT pg_backend_pid() FROM users WHERE id = $1 FOR UPDATE")
            .bind(user)
            .fetch_one(&mut *deletion)
            .await
            .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
    let check_order = async {
        crate::common::wait_for_blocked_query(&mut deletion, pid)
            .await
            .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
        sqlx::query("SELECT 1 FROM user_collection_data WHERE user_id = $1 AND collection_id = $2 FOR UPDATE NOWAIT")
            .bind(user).bind(ids[0]).fetch_one(&mut *deletion).await.unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
        deletion
            .rollback()
            .await
            .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
    };
    let ((), count) = tokio::join!(check_order, apply());
    assert_eq!(count, 4);
    let stored = async || {
        sqlx::query_as::<_, (i64, String, String)>(
            "SELECT collection_id, xmin::text, xmax::text FROM user_collection_data
         WHERE user_id = $1 AND is_favorite ORDER BY collection_id",
        )
        .bind(user)
        .fetch_all(pool)
        .await
        .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
    };
    let before = stored().await;
    assert_eq!(before.len(), 3);
    assert!(before.iter().any(|row| row.0 == ids[0]));
    assert!(before.iter().any(|row| row.0 == ids[1]));
    assert!(before.iter().all(|row| row.0 != ids[2]));
    assert_eq!(apply().await, 4);
    assert_eq!(stored().await, before);
    for id in ids {
        collections::delete(pool, id)
            .await
            .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
    }
}

#[tokio::test]
#[ignore]
async fn test_emby_full_migration_libraries_collections_users_userdata_playlists_and_history()
-> anyhow::Result<()> {
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let root = std::env::temp_dir().join(format!("linlang-emby-mig-{suffix}"));
    let movie_dir = root.join("movies");
    let tv_dir = root.join("tv");
    std::fs::create_dir_all(movie_dir.join("MigMovie"))?;
    std::fs::create_dir_all(tv_dir.join("MigShow/Season 00"))?;
    std::fs::create_dir_all(tv_dir.join("MigShow/Season 01"))?;
    std::fs::write(movie_dir.join("MigMovie/MigMovie.1080p.mkv"), b"1080p")?;
    std::fs::write(movie_dir.join("MigMovie/MigMovie.4K.mkv"), b"4k")?;
    std::fs::write(tv_dir.join("MigShow/Season 00/MigShow.S00E01.mkv"), b"s0e1")?;
    std::fs::write(tv_dir.join("MigShow/Season 01/MigShow.S01E01.mkv"), b"s1e1")?;
    let movie_dir_str = movie_dir.to_string_lossy().into_owned();
    let tv_dir_str = tv_dir.to_string_lossy().into_owned();

    let app = TestApp::spawn().await;
    let admin_name = format!("mig_admin_{suffix}");
    let (admin_id, admin_token) = create_and_login_admin(&app, &pool, &admin_name).await;
    let admin_before = emby_db::repo::users::get_by_id(&pool, admin_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;

    let source_server_id = format!("src-emby-{suffix}");
    let source_admin_id = Uuid::new_v4().simple().to_string();
    let source_guest_id = Uuid::new_v4().simple().to_string();
    let guest_name = format!("mig_guest_{suffix}");
    let movie_tmdb = unique_tmdb().to_string();
    let series_tmdb = unique_tmdb().to_string();
    let deferred_movie_tmdb = unique_tmdb().to_string();

    let mock_state = MockEmbyState {
        server_id: source_server_id.clone(),
        movie_dir: movie_dir_str.clone(),
        tv_dir: tv_dir_str.clone(),
        movie_tmdb: movie_tmdb.clone(),
        series_tmdb: series_tmdb.clone(),
        deferred_movie_tmdb: deferred_movie_tmdb.clone(),
        source_admin_id: source_admin_id.clone(),
        source_admin_name: admin_name.clone(),
        source_guest_id: source_guest_id.clone(),
        source_guest_name: guest_name.clone(),
        has_playback_reporting: Arc::new(AtomicBool::new(true)),
        history_duration_secs: Arc::new(AtomicI32::new(600)),
        fail_playlist_items: Arc::new(AtomicBool::new(false)),
        include_unresolved_playlist_item: Arc::new(AtomicBool::new(false)),
        seen_userdata_fields: Arc::new(std::sync::Mutex::new(Vec::new())),
    };
    let mock_url = spawn_mock_emby(mock_state.clone()).await;

    // 1. Preview returns libraries, users, existing Linlang users, and PlaybackReportingAvailable=true.
    let preview: Value = app
        .post("/Linlang/Import/Emby/Preview")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({ "ServerUrl": mock_url, "ApiKey": "mock-key" }))
        .send()
        .await?
        .json()
        .await?;
    assert_eq!(preview["ServerId"], source_server_id);
    assert_eq!(preview["PlaybackReportingAvailable"], true);
    assert!(
        preview["ExistingUsers"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("expected an array"))?
            .iter()
            .any(|u| u["Id"] == admin_id.to_string())
    );

    // 2. Run full one-click migration!
    let accept_resp = app
        .post("/Linlang/Import/Emby")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ServerUrl": mock_url,
            "ApiKey": "mock-key",
            "ExpectedServerId": source_server_id,
            "LibraryIds": ["lib-movies", "lib-tv", "lib-boxsets"],
            "UserIds": [source_admin_id, source_guest_id],
            "ImportAllLibraries": false,
            "ImportAllUsers": false,
            "PathMappings": [
                { "From": movie_dir_str, "To": movie_dir_str },
                { "From": tv_dir_str, "To": tv_dir_str }
            ],
            "UserMappings": [
                { "SourceUserId": source_admin_id, "TargetUserId": admin_id },
                { "SourceUserId": source_guest_id, "TargetUserId": null }
            ],
            "ImportUserData": true,
            "ImportPlaylists": true,
            "ReplaceExistingPlaylists": false,
            "ImportPlaybackHistory": true,
            "PlaybackHistoryDays": 30
        }))
        .send()
        .await?;
    assert_eq!(accept_resp.status(), StatusCode::ACCEPTED);
    let accepted: Value = accept_resp.json().await?;
    let job_id = accepted["Id"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("expected a string"))?;

    let job = wait_for_job_done(&app, &admin_token, job_id).await;
    assert_eq!(job["State"], "Completed", "job failed: {job:?}");
    assert_eq!(job["Failed"], 0, "unexpected failures: {job:?}");
    assert!(
        mock_state
            .seen_userdata_fields
            .lock()
            .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
            .iter()
            .any(|f| f.contains("UserDataPlayCount") && f.contains("UserDataLastPlayedDate")),
        "must request Emby 4.8+ UserDataPlayCount & UserDataLastPlayedDate"
    );

    // Verify existing admin account credentials, enabled state, and policy were NOT mutated.
    let admin_after = emby_db::repo::users::get_by_id(&pool, admin_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;
    assert_eq!(admin_after.password_hash, admin_before.password_hash);
    assert_eq!(admin_after.is_disabled, admin_before.is_disabled);
    assert_eq!(admin_after.policy, admin_before.policy);

    // Verify new restricted guest user was created disabled with server-managed source identity
    // and rewritten EnabledFolders / BlockedMediaFolders.
    let guest =
        emby_db::repo::users::find_by_source_identity(&pool, &source_server_id, &source_guest_id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("guest must carry server-managed source identity"))?;
    assert!(guest.is_disabled);
    assert_eq!(guest.policy["EnableAllFolders"], false);
    assert_eq!(
        guest.policy["EnabledFolders"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("expected an array"))?
            .len(),
        1
    );
    assert!(
        guest.policy["BlockedMediaFolders"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("expected an array"))?
            .iter()
            .any(|v| v == "CustomBlockedName")
    );

    // Verify collection contains BOTH Movie AND Series AND is favorited by admin!
    let collection_id: i64 = sqlx::query_scalar(
        "SELECT id FROM collections WHERE source_server_id = $1 AND source_item_id = $2",
    )
    .bind(&source_server_id)
    .bind("src-boxset-1")
    .fetch_optional(&pool)
    .await?
    .ok_or_else(|| anyhow::anyhow!("BoxSet must be imported"))?;
    let col_item_keys: Vec<i64> = sqlx::query_scalar(
        "SELECT content_id FROM collection_items WHERE collection_id = $1 ORDER BY sort_order",
    )
    .bind(collection_id)
    .fetch_all(&pool)
    .await?;
    assert_eq!(col_item_keys.len(), 2);
    assert!(
        col_item_keys
            .contains(&content_for_alias(&pool, &format!("movie:tmdb:{movie_tmdb}")).await)
    );
    assert!(
        col_item_keys
            .contains(&content_for_alias(&pool, &format!("series:tmdb:{series_tmdb}")).await)
    );
    let fav_cols =
        emby_db::repo::collections::favorite_ids(&pool, admin_id, &[collection_id]).await?;
    assert!(fav_cols.contains(&collection_id));
    check_boxset_favorite_batch(&pool, admin_id, &source_server_id).await;

    // Verify watched movie (merged across 2 versions -> play_count=3, favorite=true),
    // Season 0 resumable episode (9_000_000_000 ticks), Series favorite, and deferred movie key!
    let movie_ud: (bool, i32, bool) = sqlx::query_as(
        "SELECT played, play_count, is_favorite FROM user_item_data WHERE user_id = $1 AND content_id = $2",
    )
    .bind(admin_id)
    .bind(content_for_alias(&pool, &format!("movie:tmdb:{movie_tmdb}")).await)
    .fetch_one(&pool)
    .await?;
    assert_eq!(movie_ud, (true, 3, true));

    let ep0_ud: (bool, i64) = sqlx::query_as(
        "SELECT played, playback_position_ticks FROM user_item_data WHERE user_id = $1 AND content_id = $2",
    )
    .bind(admin_id)
    .bind(content_for_alias(&pool, &format!("episode:tmdb:{series_tmdb}:s0:e1")).await)
    .fetch_one(&pool)
    .await?;
    assert_eq!(ep0_ud, (false, 9_000_000_000));

    let series_fav: bool = sqlx::query_scalar(
        "SELECT is_favorite FROM user_item_data WHERE user_id = $1 AND content_id = $2",
    )
    .bind(admin_id)
    .bind(content_for_alias(&pool, &format!("series:tmdb:{series_tmdb}")).await)
    .fetch_one(&pool)
    .await?;
    assert!(series_fav);

    let deferred_ud: (bool, bool) = sqlx::query_as(
        "SELECT played, is_favorite FROM user_item_data WHERE user_id = $1 AND content_id = $2",
    )
    .bind(admin_id)
    .bind(content_for_alias(&pool, &format!("movie:tmdb:{deferred_movie_tmdb}")).await)
    .fetch_one(&pool)
    .await?;
    assert_eq!(deferred_ud, (true, true));

    // Verify personal video playlist preserved exact [Movie, Ep1, Movie] order + duplicates,
    // while Audio playlist was skipped!
    let (user_playlists, _) = emby_db::repo::playlists::folder_page(
        &pool,
        &emby_db::repo::playlists::FolderScope {
            user_id: admin_id,
            requested: None,
            excluded: &[],
            authorized_versions: None,
        },
        None,
        &emby_db::repo::SortSpec::parse(None, None),
        0,
        None,
    )
    .await?;
    assert_eq!(user_playlists.len(), 1);
    assert_eq!(user_playlists[0].name, "Weekend Watchlist");
    let pl_keys: Vec<i64> = sqlx::query_scalar(
        "SELECT content_id FROM playlist_items WHERE playlist_id = $1 ORDER BY sort_order",
    )
    .bind(user_playlists[0].id)
    .fetch_all(&pool)
    .await?;
    assert_eq!(
        pl_keys,
        vec![
            content_for_alias(&pool, &format!("movie:tmdb:{movie_tmdb}")).await,
            content_for_alias(&pool, &format!("episode:tmdb:{series_tmdb}:s1:e1")).await,
            content_for_alias(&pool, &format!("movie:tmdb:{movie_tmdb}")).await,
        ]
    );

    // Verify Playback Reporting history imported ONLY admin's row (leaked user filtered out!),
    // with target `user_id_raw`, `playback_method='Unknown'`, and no foreign Emby public_id!
    let admin_raw = emby_db::repo::playback_reporting::uuid_to_raw(admin_id);
    let pr_rows: Vec<(i32, String, String)> = sqlx::query_as(
        "SELECT play_duration_secs, playback_method, item_name FROM playback_activity WHERE user_id_raw = $1",
    )
    .bind(&admin_raw)
    .fetch_all(&pool)
    .await?;
    assert_eq!(pr_rows.len(), 1);
    assert_eq!(
        pr_rows[0],
        (600, "Unknown".to_string(), "MigMovie".to_string())
    );

    // 3. NON-DESTRUCTIVE RE-RUN VERIFICATION:
    //    - Admin actively marks MigMovie UNPLAYED today (`playback_position_updated_at = NOW()`).
    //    - Admin locally appends an extra entry to Weekend Watchlist.
    //    - Mock Emby increases Playback Reporting duration from 600s -> 1800s.
    //    - Re-run migration WITHOUT explicit UserMapping for guest -> guest auto-resumes via source identity!
    let movie_ver_id: i64 = sqlx::query_scalar(
        "SELECT primary_version_id FROM media_entities WHERE content_id = $1 LIMIT 1",
    )
    .bind(content_for_alias(&pool, &format!("movie:tmdb:{movie_tmdb}")).await)
    .fetch_one(&pool)
    .await?;
    emby_db::repo::playstate::mark_unplayed(&pool, admin_id, movie_ver_id).await?;
    sqlx::query(
        "INSERT INTO playlist_items (playlist_id, entry_id, content_id, sort_order) VALUES ($1, 99, $2, 99)",
    )
    .bind(user_playlists[0].id)
    .bind(crate::common::detached_content(&pool, "Movie").await)
    .execute(&pool)
    .await?;
    mock_state
        .history_duration_secs
        .store(1800, Ordering::Relaxed);

    assert!(
        emby_db::repo::collections::update_manual_metadata(
            &pool,
            collection_id,
            Some("Curated local collection"),
            Some("Protected"),
            true,
            None,
            Some(true)
        )
        .await?
    );
    let rerun_resp = app
        .post("/Linlang/Import/Emby")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ServerUrl": mock_url,
            "ApiKey": "mock-key",
            "ExpectedServerId": source_server_id,
            "LibraryIds": ["lib-boxsets"],
            "UserIds": [source_admin_id, source_guest_id],
            "UserMappings": [
                { "SourceUserId": source_admin_id, "TargetUserId": admin_id }
            ],
            "PathMappings": [
                { "From": movie_dir_str, "To": movie_dir_str },
                { "From": tv_dir_str, "To": tv_dir_str }
            ],
            "ImportUserData": true,
            "ImportPlaylists": true,
            "ReplaceExistingPlaylists": false,
            "ImportPlaybackHistory": true,
            "PlaybackHistoryDays": 30
        }))
        .send()
        .await?;
    assert_eq!(rerun_resp.status(), StatusCode::ACCEPTED);
    let rerun_job = wait_for_job_done(
        &app,
        &admin_token,
        rerun_resp.json::<Value>().await?["Id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("expected a string"))?,
    )
    .await;
    assert_eq!(
        rerun_job["State"], "Completed",
        "rerun failed: {rerun_job:?}"
    );
    let locked = emby_db::repo::collections::get_by_id(&pool, collection_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("missing locked collection"))?;
    assert!(locked.is_locked);
    assert_eq!(locked.name, "Curated local collection");
    assert_eq!(locked.overview.as_deref(), Some("Protected"));
    let preserved: Vec<i64> = sqlx::query_scalar(
        "SELECT content_id FROM collection_items WHERE collection_id = $1 ORDER BY sort_order",
    )
    .bind(collection_id)
    .fetch_all(&pool)
    .await?;
    assert_eq!(preserved, col_item_keys);
    // Guest user was auto-linked via server-managed source identity (2 linked users total).
    assert_eq!(rerun_job["SummaryJson"]["Users"]["Linked"], 2);

    // Actively unplayed movie MUST remain unplayed with play_count = 0!
    let movie_ud_after: (bool, i32) = sqlx::query_as(
        "SELECT played, play_count FROM user_item_data WHERE user_id = $1 AND content_id = $2",
    )
    .bind(admin_id)
    .bind(content_for_alias(&pool, &format!("movie:tmdb:{movie_tmdb}")).await)
    .fetch_one(&pool)
    .await?;
    assert_eq!(
        movie_ud_after,
        (false, 0),
        "older source watch must NEVER overwrite manual Mark Unplayed"
    );

    // Existing playlist MUST preserve local edit (4 items) when ReplaceExistingPlaylists=false!
    let pl_count_after: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM playlist_items WHERE playlist_id = $1")
            .bind(user_playlists[0].id)
            .fetch_one(&pool)
            .await?;
    assert_eq!(pl_count_after, 4);

    // Playback Reporting row MUST NOT duplicate and MUST update duration 600 -> 1800!
    let pr_rows_after: Vec<i32> = sqlx::query_scalar(
        "SELECT play_duration_secs FROM playback_activity WHERE user_id_raw = $1",
    )
    .bind(&admin_raw)
    .fetch_all(&pool)
    .await?;
    assert_eq!(pr_rows_after, vec![1800]);

    // 4. Incomplete playlist re-run protection: even with ReplaceExistingPlaylists=true,
    //    if Mock Emby fails with 500 OR returns an unresolvable item, existing playlist stays intact!
    mock_state
        .fail_playlist_items
        .store(true, Ordering::Relaxed);
    let fail_pl_resp = app
        .post("/Linlang/Import/Emby")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ServerUrl": mock_url,
            "ApiKey": "mock-key",
            "UserIds": [source_admin_id],
            "UserMappings": [{ "SourceUserId": source_admin_id, "TargetUserId": admin_id }],
            "ImportPlaylists": true,
            "ReplaceExistingPlaylists": true
        }))
        .send()
        .await?;
    assert_eq!(fail_pl_resp.status(), StatusCode::ACCEPTED);
    let failed_playlist = wait_for_job_done(
        &app,
        &admin_token,
        fail_pl_resp.json::<Value>().await?["Id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("expected a string"))?,
    )
    .await;
    assert_eq!(failed_playlist["Failed"], 1);
    assert_eq!(failed_playlist["SummaryJson"]["Playlists"]["Failed"], 1);
    let failures = failed_playlist["SummaryJson"]["Failures"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("expected an array"))?;
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0]["Stage"], "playlist");
    assert_eq!(
        failures[0]["ItemName"],
        format!("{admin_name} / Weekend Watchlist")
    );
    assert_eq!(failures[0]["ItemType"], "Playlist");
    assert!(failures[0].get("LibraryName").is_none());
    let pl_count_after_500: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM playlist_items WHERE playlist_id = $1")
            .bind(user_playlists[0].id)
            .fetch_one(&pool)
            .await?;
    assert_eq!(pl_count_after_500, 4);

    mock_state
        .fail_playlist_items
        .store(false, Ordering::Relaxed);
    mock_state
        .include_unresolved_playlist_item
        .store(true, Ordering::Relaxed);
    let partial_pl_resp = app
        .post("/Linlang/Import/Emby")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ServerUrl": mock_url,
            "ApiKey": "mock-key",
            "UserIds": [source_admin_id],
            "UserMappings": [{ "SourceUserId": source_admin_id, "TargetUserId": admin_id }],
            "ImportPlaylists": true,
            "ReplaceExistingPlaylists": true
        }))
        .send()
        .await?;
    assert_eq!(partial_pl_resp.status(), StatusCode::ACCEPTED);
    let _ = wait_for_job_done(
        &app,
        &admin_token,
        partial_pl_resp.json::<Value>().await?["Id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("expected a string"))?,
    )
    .await;
    let pl_count_after_unresolved: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM playlist_items WHERE playlist_id = $1")
            .bind(user_playlists[0].id)
            .fetch_one(&pool)
            .await?;
    assert_eq!(
        pl_count_after_unresolved, 4,
        "unresolved source member must prevent overwriting existing playlist"
    );

    let _ = std::fs::remove_dir_all(&root);
    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_emby_migration_sync_validation_expected_server_id_and_no_pr_plugin()
-> anyhow::Result<()> {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let (admin_id, admin_token) =
        create_and_login_admin(&app, &pool, &format!("mig_val_{suffix}")).await;

    let mock_state = MockEmbyState {
        server_id: format!("src-no-pr-{suffix}"),
        movie_dir: "/unused/movies".into(),
        tv_dir: "/unused/tv".into(),
        movie_tmdb: unique_tmdb().to_string(),
        series_tmdb: unique_tmdb().to_string(),
        deferred_movie_tmdb: unique_tmdb().to_string(),
        source_admin_id: Uuid::new_v4().simple().to_string(),
        source_admin_name: format!("src_admin_{suffix}"),
        source_guest_id: Uuid::new_v4().simple().to_string(),
        source_guest_name: format!("src_guest_{suffix}"),
        has_playback_reporting: Arc::new(AtomicBool::new(false)),
        history_duration_secs: Arc::new(AtomicI32::new(60)),
        fail_playlist_items: Arc::new(AtomicBool::new(false)),
        include_unresolved_playlist_item: Arc::new(AtomicBool::new(false)),
        seen_userdata_fields: Arc::new(std::sync::Mutex::new(Vec::new())),
    };
    let mock_url = spawn_mock_emby(mock_state.clone()).await;

    // 1. Preview gracefully reports PlaybackReportingAvailable=false when plugin returns 404.
    let preview: Value = app
        .post("/Linlang/Import/Emby/Preview")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({ "ServerUrl": mock_url, "ApiKey": "mock-key" }))
        .send()
        .await?
        .json()
        .await?;
    assert_eq!(preview["PlaybackReportingAvailable"], false);

    // 2. Synchronous 400 validation checks before job creation:
    // (a) Duplicate target user mapping
    let r = app
        .post("/Linlang/Import/Emby")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ServerUrl": mock_url,
            "ApiKey": "mock-key",
            "UserIds": [mock_state.source_admin_id, mock_state.source_guest_id],
            "UserMappings": [
                { "SourceUserId": mock_state.source_admin_id, "TargetUserId": admin_id },
                { "SourceUserId": mock_state.source_guest_id, "TargetUserId": admin_id }
            ],
            "ImportUserData": true
        }))
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);

    // (b) Non-existent target user UUID
    let r = app
        .post("/Linlang/Import/Emby")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ServerUrl": mock_url,
            "ApiKey": "mock-key",
            "UserIds": [mock_state.source_admin_id],
            "UserMappings": [
                { "SourceUserId": mock_state.source_admin_id, "TargetUserId": Uuid::new_v4() }
            ],
            "ImportUserData": true
        }))
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);

    // (c) User data toggle without any selected user
    let r = app
        .post("/Linlang/Import/Emby")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ServerUrl": mock_url,
            "ApiKey": "mock-key",
            "LibraryIds": ["lib-boxsets"],
            "ImportUserData": true
        }))
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);

    // ImportAllUsers must still validate every explicit source mapping.
    let typo = app
        .post_auth("/Linlang/Import/Emby", &admin_token)
        .json(&json!({
            "ServerUrl": mock_url, "ApiKey":"mock-key", "ImportAllUsers":true,
            "UserMappings":[{"SourceUserId":"missing-user","TargetUserId":admin_id}],
            "ImportUserData":true
        }))
        .send()
        .await?;
    assert_eq!(typo.status(), StatusCode::ACCEPTED);
    let typo = typo.json::<Value>().await?;
    let failed = wait_for_job_done(
        &app,
        &admin_token,
        typo["Id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("missing job ID"))?,
    )
    .await;
    assert_eq!(failed["State"], "Failed", "{failed}");

    // 3. ExpectedServerId drift aborts job cleanly without writing user data!
    let drift_resp = app
        .post("/Linlang/Import/Emby")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ServerUrl": mock_url,
            "ApiKey": "mock-key",
            "ExpectedServerId": "wrong-server-id",
            "UserIds": [mock_state.source_admin_id],
            "UserMappings": [
                { "SourceUserId": mock_state.source_admin_id, "TargetUserId": admin_id }
            ],
            "ImportUserData": true
        }))
        .send()
        .await?;
    assert_eq!(drift_resp.status(), StatusCode::ACCEPTED);
    let drift_job = wait_for_job_done(
        &app,
        &admin_token,
        drift_resp.json::<Value>().await?["Id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("expected a string"))?,
    )
    .await;
    assert_eq!(drift_job["State"], "Failed");
    assert!(drift_job["Error"].as_str().unwrap_or("").contains("不一致"));
    assert_import_survives_disconnected_caller(&app, &mock_url).await;
    let first: Vec<Value> = app
        .get_auth("/Linlang/Import/Emby?limit=1", &admin_token)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(first.len(), 1);
    let cursor = first[0]["Id"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("missing cursor"))?;
    let next: Vec<Value> = app
        .get_auth(
            &format!("/Linlang/Import/Emby?cursor={cursor}&limit=1"),
            &admin_token,
        )
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(next.len(), 1);
    assert_ne!(next[0]["Id"], cursor);
    Ok(())
}

async fn assert_import_survives_disconnected_caller(app: &TestApp, source: &str) {
    use emby_app::emby_migration::{list_import_jobs, start_import_job};
    let service = app.state.migration_service(Arc::default());
    let request = serde_json::from_value(json!({
        "ServerUrl": source,
        "ApiKey": "mock-key",
        "ExpectedServerId": "wrong-server-id",
        "LibraryIds": ["lib-boxsets"]
    }))
    .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
    // No user mappings require a lookup. On this single-thread runtime the
    // first suspension is the admission acknowledgement, before the owner runs.
    let mut start = Box::pin(start_import_job(&service, request));
    assert!(futures_util::poll!(&mut start).is_pending());
    drop(start);
    assert!(
        app.state
            .jobs
            .wait_for_active_jobs(Duration::from_secs(15))
            .await
    );
    let jobs = list_import_jobs(&service)
        .await
        .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
    let job = jobs
        .iter()
        .find(|job| {
            job.scope == "Libraries"
                && job.source_url.trim_end_matches('/') == source.trim_end_matches('/')
        })
        .unwrap_or_else(|| panic!("disconnected admission must still create the import job"));
    assert!(job.started_at.is_some() && job.completed_at.is_some());
    assert!(
        job.error
            .as_deref()
            .is_some_and(|error| error.contains("不一致"))
    );
    assert!(service.try_begin_emby_migration().is_ok());
}

#[tokio::test]
#[ignore]
async fn test_emby_migration_rejects_explicit_and_autoresume_user_collision() -> anyhow::Result<()>
{
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let (_, admin_token) =
        create_and_login_admin(&app, &pool, &format!("mig_col_adm_{suffix}")).await;

    let source_server_id = format!("src-col-srv-{suffix}");
    let source_user_a = format!("src-user-a-{suffix}");
    let source_user_b = format!("src-user-b-{suffix}");
    let tmdb_a = unique_tmdb().to_string();
    let tmdb_b = unique_tmdb().to_string();

    // Pre-create local user X previously imported from source_user_a on source_server_id.
    let local_x = emby_db::repo::users::insert_imported(
        &pool,
        &format!("imported_a_{suffix}"),
        "pw",
        &json!({ "IsAdministrator": false, "IsDisabled": true }),
        &json!({}),
        &source_server_id,
        &source_user_a,
    )
    .await?;

    // Minimal Mock Emby with users A and B having distinct watched movies.
    let srv_id = source_server_id.clone();
    let uid_a = source_user_a.clone();
    let uid_b = source_user_b.clone();
    let t_a = tmdb_a.clone();
    let t_b = tmdb_b.clone();
    let router = Router::new()
        .route(
            "/System/Info",
            get(move || {
                let id = srv_id.clone();
                async move { Json(json!({ "Id": id, "ServerName": "ColSrc", "Version": "4.10.3.0" })) }
            }),
        )
        .route(
            "/Library/VirtualFolders",
            get(|| async { Json(json!([])) }),
        )
        .route(
            "/Users/Query",
            get({
                let uid_a = uid_a.clone();
                let uid_b = uid_b.clone();
                move || {
                    let uid_a = uid_a.clone();
                    let uid_b = uid_b.clone();
                    async move {
                        Json(json!({
                            "Items": [
                                { "Id": uid_a, "Name": "UserA", "Policy": {}, "Configuration": {} },
                                { "Id": uid_b, "Name": "UserB", "Policy": {}, "Configuration": {} }
                            ],
                            "TotalRecordCount": 2
                        }))
                    }
                }
            }),
        )
        .route(
            "/user_usage_stats/UserPlaylist",
            get(|| async { StatusCode::NOT_FOUND }),
        )
        .route(
            "/Users/{uid}/Items",
            get(move |AxumPath(uid): AxumPath<String>, Query(q): Query<HashMap<String, String>>| {
                let uid_a = uid_a.clone();
                let uid_b = uid_b.clone();
                let t_a = t_a.clone();
                let t_b = t_b.clone();
                async move {
                    if q.get("IsPlayed").map(String::as_str) == Some("true") {
                        if uid == uid_a {
                            return Json(json!({
                                "Items": [{
                                    "Id": "m-a", "Name": "MovieA", "Type": "Movie",
                                    "ProviderIds": { "Tmdb": t_a },
                                    "UserData": { "Played": true, "PlayCount": 1 }
                                }],
                                "TotalRecordCount": 1
                            }));
                        }
                        if uid == uid_b {
                            return Json(json!({
                                "Items": [{
                                    "Id": "m-b", "Name": "MovieB", "Type": "Movie",
                                    "ProviderIds": { "Tmdb": t_b },
                                    "UserData": { "Played": true, "PlayCount": 1 }
                                }],
                                "TotalRecordCount": 1
                            }));
                        }
                    }
                    Json(json!({ "Items": [], "TotalRecordCount": 0 }))
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let mock_url = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    // Select both A (unmapped -> auto-resume to local_x) and B (explicitly mapped to local_x).
    let resp = app
        .post("/Linlang/Import/Emby")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ServerUrl": mock_url,
            "ApiKey": "mock-key",
            "UserIds": [source_user_a, source_user_b],
            "UserMappings": [
                { "SourceUserId": source_user_b, "TargetUserId": local_x }
            ],
            "ImportUserData": true
        }))
        .send()
        .await?;

    // Must fail either synchronously (400) or immediately in job before writing ANY user data!
    if resp.status() == StatusCode::ACCEPTED {
        let job_id = resp.json::<Value>().await?["Id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("expected a string"))?
            .to_string();
        let job = wait_for_job_done(&app, &admin_token, &job_id).await;
        assert_eq!(
            job["State"], "Failed",
            "explicit + auto-resume collision into same local user must fail"
        );
    } else {
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    let leaked_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM user_item_data WHERE user_id = $1 AND content_id IN (SELECT content_id FROM content_keys WHERE data_key IN ($2, $3))",
    )
    .bind(local_x)
    .bind(format!("movie:tmdb:{tmdb_a}"))
    .bind(format!("movie:tmdb:{tmdb_b}"))
    .fetch_one(&pool)
    .await?;
    assert_eq!(
        leaked_count, 0,
        "collision must abort before writing any user data into local_x"
    );
    Ok(())
}

async fn check_recreated_person(
    pool: &emby_db::PgPool,
    row: &emby_db::repo::items::MigrationTargetRow,
    owner: &emby_db::repo::scrape_tracking::ObservedScrapeIdentity,
) -> anyhow::Result<()> {
    use emby_db::repo::{items, people};
    let mut stubs = [people::PersonStub {
        identity_key: format!("actor-{}", Uuid::new_v4()),
        name: "Local actor".into(),
        provider_ids: json!({}),
        image_url: None,
    }];
    let mut stale = people::upsert_import_stubs(pool, &mut stubs)
        .await?
        .pop()
        .ok_or_else(|| anyhow::anyhow!("missing actor"))?;
    let live_id = stale.id;
    stale.id = -1;
    assert!(matches!(
        people::import_portrait(pool, &stale, "/tmp/stale.jpg", "stale").await,
        Err(emby_db::DbError::Conflict(_))
    ));
    let refresh = people::PersonMetadataRefresh {
        name: "Stale",
        overview: None,
        provider_ids: &stale.provider_ids,
        external_urls: &stale.external_urls,
        premiere_date: None,
        production_locations: &stale.production_locations,
        image_url: None,
        image_path: None,
        primary_image_tag: None,
    };
    assert!(matches!(
        people::import_profile(pool, &stale, refresh).await,
        Err(emby_db::DbError::Conflict(_))
    ));
    let live = people::get_by_id(pool, live_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("missing actor"))?;
    assert_eq!(live.name, "Local actor");
    assert_eq!(live.image_path, None);
    let edit = items::MediaItemUpdate {
        people: Some(json!([{"Id":stale.identity_key, "Name":"Stale actor"}])),
        ..Default::default()
    };
    let credits = [people::ResolvedCredit {
        person_id: stale.id,
        identity_key: stale.identity_key,
    }];
    let result = edit
        .apply_imported_checked(
            pool,
            items::MigrationMetadata {
                observed: owner,
                physical: Some(row),
                number: None,
                media: None,
                chapters: None,
                credits: &credits,
            },
        )
        .await;
    assert!(matches!(result, Err(emby_db::DbError::Conflict(_))));
    Ok(())
}

async fn check_migration_targets(
    pool: &emby_db::PgPool,
    library: i64,
    path: String,
) -> anyhow::Result<()> {
    use emby_db::repo::{images, items};
    let (mut row, observed) = items::migration_targets_by_paths(pool, library, &[path])
        .await?
        .pop()
        .ok_or_else(|| anyhow::anyhow!("missing physical movie"))?;
    assert!(row.physical);
    check_recreated_person(pool, &row, &observed).await?;
    row.path.push_str(".stale");
    let edit = items::MediaItemUpdate {
        name: Some("Stale".into()),
        ..Default::default()
    };
    let stale = edit
        .apply_imported_checked(
            pool,
            items::MigrationMetadata {
                physical: Some(&row),
                observed: &observed,
                number: None,
                media: None,
                chapters: Some(&json!([])),
                credits: &[],
            },
        )
        .await;
    assert!(matches!(stale, Err(emby_db::DbError::Conflict(_))));
    assert_eq!(
        items::get_by_id(pool, row.id)
            .await?
            .map(|r| r.name)
            .as_deref(),
        Some("Movie One")
    );

    let tx = emby_db::begin_tx(pool).await?;
    let mut image = images::StagedImage {
        image_type: "Chapter".into(),
        image_index: 0,
        path: "/tmp/shared.jpg".into(),
        tag: "shared".into(),
        width: None,
        height: None,
        size: None,
        format: "jpg".into(),
        reused_blob: true,
    };
    for index in [0, 1] {
        image.image_index = index;
        images::publish_imported_images_tx(
            &tx,
            &observed,
            &[images::StagedImportedImage::Downloaded {
                previous: None,
                image: &image,
            }],
        )
        .await?;
        assert_eq!(
            images::lock_owner_image_tx(&tx, "Entity", row.entity_id, &image).await?,
            Some((image.path.clone(), image.tag.clone()))
        );
    }
    image.tag = "stale".into();
    assert!(matches!(
        images::publish_imported_images_tx(
            &tx,
            &observed,
            &[images::StagedImportedImage::Downloaded {
                previous: None,
                image: &image,
            }],
        )
        .await,
        Err(emby_db::DbError::Conflict(_))
    ));
    tx.rollback().await?;
    Ok(())
}

async fn check_container_guards(
    pool: &emby_db::PgPool,
    server: &str,
    version: i64,
) -> anyhow::Result<()> {
    use emby_db::repo::{collections, playlists, user_data_key::ResolvedMediaRef};
    let refs = [
        ResolvedMediaRef::local(version),
        ResolvedMediaRef::local(version),
    ];
    let providers = json!({});
    let import = || {
        collections::upsert_imported_checked(
            pool, server, "guard", "Source", None, &providers, false, &refs, true,
        )
    };
    let result = import().await?;
    assert_eq!(result.unresolved_after_lock, 0);
    let snapshot = result
        .snapshot
        .ok_or_else(|| anyhow::anyhow!("missing snapshot"))?;
    assert_eq!(
        emby_db::repo::items::query_ordered_version_ids(
            pool,
            &emby_db::repo::items::ItemQuery {
                collection_id: Some(snapshot.id),
                ..Default::default()
            },
        )
        .await?,
        [version]
    );
    assert!(
        collections::update_manual_metadata(
            pool,
            snapshot.id,
            Some("Admin"),
            None,
            false,
            None,
            Some(true)
        )
        .await?
    );
    let tx = emby_db::begin_tx(pool).await?;
    assert!(matches!(
        snapshot.lock_for_import(&tx).await,
        Err(emby_db::DbError::Conflict(_))
    ));
    tx.rollback().await?;
    assert!(matches!(
        snapshot.adopt_lock(pool).await,
        Err(emby_db::DbError::Conflict(_))
    ));
    assert_eq!(
        import().await?.outcome,
        collections::CollectionUpsertOutcome::PreservedLocked { id: snapshot.id }
    );
    assert_eq!(
        collections::get_by_id(pool, snapshot.id)
            .await?
            .map(|r| r.name)
            .as_deref(),
        Some("Admin")
    );
    assert!(matches!(
        playlists::upsert_imported_with_refs(
            pool,
            Uuid::new_v4(),
            server,
            "missing",
            "No user",
            None,
            &refs,
            true,
            false
        )
        .await,
        Err(emby_db::DbError::Conflict(_))
    ));
    collections::delete(pool, snapshot.id).await?;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_emby_migration_preserves_containers_on_post_lock_missing_and_malformed_dto()
-> anyhow::Result<()> {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let (admin_id, admin_token) =
        create_and_login_admin(&app, &pool, &format!("mig_cnt_{suffix}")).await;

    let lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("CntLib_{suffix}"),
        "movies",
        &json!([format!("/tmp/cnt_{suffix}")]),
        &json!({}),
    )
    .await?;
    let tmdb1 = unique_tmdb().to_string();
    let tmdb2 = unique_tmdb().to_string();
    let m1 = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            library_id: lib_id,
            item_type: "Movie".into(),
            name: "Movie One".into(),
            sort_name: Some("movie one".into()),
            path: Some(format!("/tmp/cnt_{suffix}/m1.mkv")),
            production_year: Some(2020),
            run_time_ticks: Some(1_000_000),
            provider_ids: json!({ "Tmdb": tmdb1 }),
            ..Default::default()
        },
    )
    .await?;
    let m2 = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            library_id: lib_id,
            item_type: "Movie".into(),
            name: "Movie Two".into(),
            sort_name: Some("movie two".into()),
            path: Some(format!("/tmp/cnt_{suffix}/m2.mkv")),
            production_year: Some(2021),
            run_time_ticks: Some(1_000_000),
            provider_ids: json!({ "Tmdb": tmdb2 }),
            ..Default::default()
        },
    )
    .await?;

    let source_server_id = format!("src-cnt-srv-{suffix}");
    let import = app.state.indexing.begin_library_import(lib_id);
    let response = app
        .delete_auth(
            &format!("/Library/VirtualFolders?Id={lib_id}"),
            &admin_token,
        )
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    drop(import);
    check_migration_targets(&pool, lib_id, format!("/tmp/cnt_{suffix}/m1.mkv")).await?;
    check_container_guards(&pool, &source_server_id, m1).await?;
    // Simulate a winning insert which cannot be seen by a preflight SELECT.
    // Wait until the second importer actually reaches the unique index.
    let winning_content = emby_db::repo::items::get_by_ids_projected(
        &pool,
        &[m1],
        emby_db::repo::items::MediaItemFields::BASIC,
    )
    .await?
    .into_iter()
    .find(|r| r.id == m1)
    .ok_or_else(|| anyhow::anyhow!("missing m1"))?
    .content_id;
    let mut winner = pool.begin().await?;
    let (col, blocker): (i64, i32) = sqlx::query_as(
        "INSERT INTO collections(name, source_server_id, source_item_id)
         VALUES ('winner', $1, 'race') RETURNING id, pg_backend_pid()",
    )
    .bind(&source_server_id)
    .fetch_one(&mut *winner)
    .await?;
    sqlx::query("INSERT INTO collection_items(collection_id, content_id) VALUES ($1, $2)")
        .bind(col)
        .bind(winning_content)
        .execute(&mut *winner)
        .await?;
    let providers = json!({});
    let (result, ()) = tokio::join!(
        emby_db::repo::collections::upsert_imported_with_refs(
            &pool,
            &source_server_id,
            "race",
            "metadata",
            None,
            &providers,
            false,
            &[],
            false,
        ),
        async {
            crate::common::wait_for_blocked_query(&mut winner, blocker)
                .await
                .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
            winner
                .commit()
                .await
                .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
        }
    );
    assert_eq!(
        result?,
        emby_db::repo::collections::CollectionUpsertOutcome::PreservedIncomplete { id: col }
    );
    assert_eq!(
        emby_db::repo::items::query_ordered_version_ids(
            &pool,
            &emby_db::repo::items::ItemQuery {
                collection_id: Some(col),
                ..Default::default()
            },
        )
        .await?,
        [m1]
    );
    assert_eq!(
        emby_db::repo::collections::get_by_id(&pool, col)
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?
            .name,
        "metadata"
    );

    let mut winner = pool.begin().await?;
    let (pl, blocker): (i64, i32) = sqlx::query_as(
        "INSERT INTO playlists(name, user_id, source_server_id, source_item_id)
         VALUES ('winner', $1, $2, 'race') RETURNING id, pg_backend_pid()",
    )
    .bind(admin_id)
    .bind(&source_server_id)
    .fetch_one(&mut *winner)
    .await?;
    sqlx::query("INSERT INTO playlist_items(playlist_id, entry_id, content_id) VALUES ($1, 1, $2)")
        .bind(pl)
        .bind(winning_content)
        .execute(&mut *winner)
        .await?;
    let (result, ()) = tokio::join!(
        emby_db::repo::playlists::upsert_imported_with_refs(
            &pool,
            admin_id,
            &source_server_id,
            "race",
            "ignored",
            None,
            &[],
            false,
            false,
        ),
        async {
            crate::common::wait_for_blocked_query(&mut winner, blocker)
                .await
                .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
            winner
                .commit()
                .await
                .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
        }
    );
    assert_eq!(
        result?,
        emby_db::repo::playlists::PlaylistUpsertOutcome::SkippedExisting { id: pl }
    );
    assert_eq!(
        emby_db::repo::playlists::get_by_id(&pool, pl)
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?
            .name,
        "winner"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT content_id FROM playlist_items WHERE playlist_id = $1 ORDER BY sort_order",
        )
        .bind(pl)
        .fetch_all(&pool)
        .await?[0],
        winning_content
    );

    let refs_full = vec![
        emby_db::repo::user_data_key::ResolvedMediaRef::local(m1),
        emby_db::repo::user_data_key::ResolvedMediaRef::local(m2),
    ];
    let col_outcome = emby_db::repo::collections::upsert_imported_with_refs(
        &pool,
        &source_server_id,
        "col-1",
        "Existing Col",
        None,
        &json!({}),
        false,
        &refs_full,
        true,
    )
    .await?;
    let col_id = col_outcome.id();
    let pl_outcome = emby_db::repo::playlists::upsert_imported_with_refs(
        &pool,
        admin_id,
        &source_server_id,
        "pl-1",
        "Existing PL",
        Some("Video"),
        &[
            emby_db::repo::user_data_key::ResolvedMediaRef::local(m1),
            emby_db::repo::user_data_key::ResolvedMediaRef::local(m2),
            emby_db::repo::user_data_key::ResolvedMediaRef::local(m1),
        ],
        true,
        false,
    )
    .await?;
    let pl_id = match pl_outcome {
        emby_db::repo::playlists::PlaylistUpsertOutcome::Created {
            id, member_count, ..
        } => {
            assert_eq!(member_count, 3);
            id
        }
        other => panic!("expected Created, got {other:?}"),
    };

    // Reimporting the same list keeps both the client-visible occurrence IDs
    // and the parent ETags. A collection deduplicates the same input.
    let publish = async |ids: &[i64], name: &str| {
        let members: Vec<_> = ids
            .iter()
            .copied()
            .map(emby_db::repo::user_data_key::ResolvedMediaRef::local)
            .collect();
        emby_db::repo::playlists::upsert_imported_with_refs(
            &pool,
            admin_id,
            &source_server_id,
            "pl-1",
            name,
            Some("Video"),
            &members,
            true,
            false,
        )
        .await
        .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
        emby_db::repo::collections::upsert_imported_with_refs(
            &pool,
            &source_server_id,
            "col-1",
            "Existing Col",
            None,
            &json!({}),
            false,
            &members,
            true,
        )
        .await
        .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
    };
    let parents = || {
        sqlx::query_as::<_, (i64, i64)>(
            "SELECT p.xmin::text::bigint, c.xmin::text::bigint FROM playlists p, collections c
         WHERE p.id=$1 AND c.id=$2",
        )
        .bind(pl_id)
        .bind(col_id)
        .fetch_one(&pool)
    };
    let entries = || {
        sqlx::query_as::<_,(i64,i64)>(
        "SELECT entry_id, xmin::text::bigint FROM playlist_items WHERE playlist_id=$1 ORDER BY sort_order, entry_id"
    ).bind(pl_id).fetch_all(&pool)
    };
    let members = || {
        sqlx::query_as::<_,(i64,chrono::DateTime<chrono::Utc>,i64)>(
        "SELECT content_id, added_at, xmin::text::bigint FROM collection_items WHERE collection_id=$1 ORDER BY sort_order"
    ).bind(col_id).fetch_all(&pool)
    };
    let versions = parents().await?;
    let old = entries().await?;
    let original_members = members().await?;
    publish(&[m1, m2, m1], "Existing PL").await;
    assert_eq!(parents().await?, versions);
    assert_eq!(entries().await?, old);
    assert_eq!(members().await?, original_members);
    publish(&[m1, m2, m1], "Only name changed").await;
    let renamed = parents().await?;
    assert_ne!(renamed.0, versions.0);
    assert_eq!(renamed.1, versions.1);
    assert_eq!(entries().await?, old);
    publish(&[m2, m1, m1], "Only name changed").await;
    let reordered = entries().await?;
    assert_eq!(reordered[0].0, old[1].0);
    assert_eq!(reordered[1].0, old[0].0);
    assert_eq!(reordered[2], old[2]);
    let swapped = members().await?;
    for (item, prior) in swapped.iter().zip(original_members.iter().rev()) {
        assert_eq!((item.0, item.1), (prior.0, prior.1));
    }
    publish(&[m2], "Only name changed").await;
    assert_eq!(entries().await?, &reordered[..1]);
    assert_eq!(members().await?, &swapped[..1]);
    publish(&[], "Only name changed").await;
    assert!(entries().await?.is_empty());
    assert!(members().await?.is_empty());
    publish(&[m1, m2, m1], "Existing PL").await;
    assert!(
        entries()
            .await?
            .iter()
            .all(|item| !old.iter().any(|old| old.0 == item.0))
    );

    // A previous removal can leave gaps in the stored positions.
    sqlx::query(
        "UPDATE playlist_items SET sort_order=sort_order+1 WHERE playlist_id=$1 AND sort_order>0",
    )
    .bind(pl_id)
    .execute(&pool)
    .await?;
    sqlx::query("UPDATE collection_items SET sort_order=sort_order+1 WHERE collection_id=$1 AND sort_order>0")
        .bind(col_id).execute(&pool).await?;
    let sparse = (parents().await?, entries().await?, members().await?);
    publish(&[m1, m2, m1], "Existing PL").await;
    assert_eq!(
        (parents().await?, entries().await?, members().await?),
        sparse
    );

    // (a) Post-lock missing version (simulating concurrent delete between outside resolution and DB tx):
    // must NOT wipe M2 from existing collection or playlist!
    let refs_with_vanished = vec![
        emby_db::repo::user_data_key::ResolvedMediaRef::local(m1),
        emby_db::repo::user_data_key::ResolvedMediaRef::local(999_999_999),
    ];
    let col_retry = emby_db::repo::collections::upsert_imported_with_refs(
        &pool,
        &source_server_id,
        "col-1",
        "Existing Col",
        None,
        &json!({}),
        false,
        &refs_with_vanished,
        true,
    )
    .await?;
    assert_eq!(
        col_retry,
        emby_db::repo::collections::CollectionUpsertOutcome::PreservedIncomplete { id: col_id }
    );
    let col_members: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM collection_items WHERE collection_id = $1")
            .bind(col_id)
            .fetch_one(&pool)
            .await?;
    assert_eq!(
        col_members, 2,
        "post-lock missing member must preserve existing collection members"
    );

    let pl_retry = emby_db::repo::playlists::upsert_imported_with_refs(
        &pool,
        admin_id,
        &source_server_id,
        "pl-1",
        "Existing PL",
        Some("Video"),
        &refs_with_vanished,
        true,
        false,
    )
    .await?;
    assert_eq!(
        pl_retry,
        emby_db::repo::playlists::PlaylistUpsertOutcome::PreservedIncomplete { id: pl_id }
    );
    let pl_members: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM playlist_items WHERE playlist_id = $1")
            .bind(pl_id)
            .fetch_one(&pool)
            .await?;
    assert_eq!(
        pl_members, 3,
        "post-lock missing member must preserve existing playlist members"
    );

    // (b) Malformed DTO (member missing Id) in Mock Emby playlist items with ReplaceExistingPlaylists=true
    // must also preserve existing 3 playlist items!
    let srv_id = source_server_id.clone();
    let src_uid = format!("src-cnt-u-{suffix}");
    let t1 = tmdb1.clone();
    let malformed_case = Arc::new(AtomicBool::new(false));
    let unknown_type = Arc::clone(&malformed_case);
    let router = Router::new()
        .route(
            "/System/Info",
            get(move || {
                let id = srv_id.clone();
                async move { Json(json!({ "Id": id, "ServerName": "CntSrc", "Version": "4.10.3.0" })) }
            }),
        )
        .route("/Library/VirtualFolders", get(|| async { Json(json!([])) }))
        .route(
            "/Users/Query",
            get({
                let src_uid = src_uid.clone();
                move || {
                    let src_uid = src_uid.clone();
                    async move {
                        Json(json!({
                            "Items": [{ "Id": src_uid, "Name": "U", "Policy": {}, "Configuration": {} }],
                            "TotalRecordCount": 1
                        }))
                    }
                }
            }),
        )
        .route(
            "/user_usage_stats/UserPlaylist",
            get(|| async { StatusCode::NOT_FOUND }),
        )
        .route(
            "/Users/{uid}/Items",
            get(|Query(q): Query<HashMap<String, String>>| async move {
                if q.get("IncludeItemTypes").map(String::as_str) == Some("Playlist") {
                    return Json(json!({
                        "Items": [{ "Id": "pl-1", "Name": "Existing PL", "MediaType": "Video" }],
                        "TotalRecordCount": 1
                    }));
                }
                Json(json!({ "Items": [], "TotalRecordCount": 0 }))
            }),
        )
        .route(
            "/Playlists/{pid}/Items",
            get(move || {
                let t1 = t1.clone();
                let malformed = if unknown_type.load(Ordering::SeqCst) {
                    json!({"Id":"src-unknown","Type":"Movi"})
                } else {
                    json!({"Type":"Movie","Name":"Malformed missing Id"})
                };
                async move {
                    Json(json!({
                        "Items": [
                            { "Id": "src-m1", "Type": "Movie", "ProviderIds": { "Tmdb": t1 } },
                            malformed
                        ],
                        "TotalRecordCount": 2
                    }))
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let mock_url = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    for unknown in [false, true] {
        malformed_case.store(unknown, Ordering::SeqCst);
        let resp = app
            .post("/Linlang/Import/Emby")
            .header("X-Emby-Authorization", emby_auth_header(&admin_token))
            .json(&json!({
                "ServerUrl": mock_url,
                "ApiKey": "mock-key",
                "UserIds": [src_uid],
                "UserMappings": [{ "SourceUserId": src_uid, "TargetUserId": admin_id }],
                "ImportPlaylists": true,
                "ReplaceExistingPlaylists": true
            }))
            .send()
            .await?;
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let job_id = resp.json::<Value>().await?["Id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("expected a string"))?
            .to_string();
        let _ = wait_for_job_done(&app, &admin_token, &job_id).await;

        let pl_members_after: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM playlist_items WHERE playlist_id = $1")
                .bind(pl_id)
                .fetch_one(&pool)
                .await?;
        assert_eq!(
            pl_members_after, 3,
            "malformed playlist member must preserve playlist, unknown type = {unknown}"
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_emby_migration_locked_deferred_ambiguity_skips_prewrite() -> anyhow::Result<()> {
    let _app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let lib_a = emby_db::repo::libraries::insert(
        &pool,
        &format!("AmbLibA_{suffix}"),
        "movies",
        &json!([format!("/tmp/amb_a_{suffix}")]),
        &json!({}),
    )
    .await?;
    let lib_b = emby_db::repo::libraries::insert(
        &pool,
        &format!("AmbLibB_{suffix}"),
        "movies",
        &json!([format!("/tmp/amb_b_{suffix}")]),
        &json!({}),
    )
    .await?;

    let shared_imdb = format!("tt{}", unique_tmdb());
    let tmdb_a = unique_tmdb().to_string();
    let tmdb_b = unique_tmdb().to_string();

    for (lib_id, name, path, tmdb) in [
        (
            lib_a,
            "AmbMovieA",
            format!("/tmp/amb_a_{suffix}/a.mkv"),
            tmdb_a,
        ),
        (
            lib_b,
            "AmbMovieB",
            format!("/tmp/amb_b_{suffix}/b.mkv"),
            tmdb_b,
        ),
    ] {
        let ver_id = emby_db::repo::items::insert(
            &pool,
            &emby_db::repo::items::MediaItemInsert {
                library_id: lib_id,
                item_type: "Movie".into(),
                name: name.into(),
                sort_name: Some(name.to_ascii_lowercase()),
                path: Some(path),
                ..Default::default()
            },
        )
        .await?;
        emby_db::repo::items::update_metadata(
            &pool,
            ver_id,
            &emby_db::repo::items::MediaItemUpdate {
                provider_ids: Some(json!({ "Imdb": shared_imdb, "Tmdb": tmdb })),
                ..Default::default()
            },
        )
        .await?;
    }

    // Two distinct local UDKs exist for the same IMDb ID.
    // Under lock, resolve_media_refs_locked_in_tx MUST detect ambiguity and return None
    // (NOT fall back to pre-writing `movie:imdb:{shared_imdb}`).
    let tx = emby_db::begin_tx(&pool).await?;
    let resolved = emby_db::repo::user_data_key::resolve_media_refs_locked_in_tx(
        &tx,
        &[
            emby_db::repo::user_data_key::ResolvedMediaRef::DeferredProviderKey {
                canonical_key: format!("movie:imdb:{shared_imdb}"),
                media_type: "Movie".into(),
                lookup_providers: vec![("imdb".into(), shared_imdb.clone())],
                item_providers: vec![("imdb".into(), shared_imdb.clone())],
                parent_index_number: None,
                index_number: None,
                index_number_end: None,
            },
        ],
    )
    .await?;
    tx.commit().await?;
    assert_eq!(
        resolved,
        vec![None],
        "ambiguous landed entities under lock must return None instead of pre-writing canonical_key"
    );
    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_emby_migration_deferred_attach_preserves_manual_mark_unplayed_zero_count_and_null_date()
-> anyhow::Result<()> {
    let _app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let user_id = emby_db::repo::users::insert(
        &pool,
        &format!("def_unp_{suffix}"),
        "",
        &json!({ "IsAdministrator": false, "IsDisabled": false }),
        &json!({}),
    )
    .await?;
    let lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("DefLib_{suffix}"),
        "movies",
        &json!([format!("/tmp/def_{suffix}")]),
        &json!({}),
    )
    .await?;

    // Unscraped content has its own ID but no trusted alias.
    let movie_ver = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            library_id: lib_id,
            item_type: "Movie".into(),
            name: "UnscrapedFilm".into(),
            sort_name: Some("unscrapedfilm".into()),
            path: Some(format!("/tmp/def_{suffix}/film.mkv")),
            provider_ids: json!({}),
            ..Default::default()
        },
    )
    .await?;
    let old_key = crate::common::content_for_version(&pool, movie_ver).await;
    crate::common::assert_no_alias(&pool, old_key).await;

    // 2. User explicitly Marks Unplayed at NOW() -> played=false, play_count=0, last_played_date=NULL, playback_position_updated_at=NOW().
    emby_db::repo::playstate::mark_unplayed(&pool, user_id, movie_ver).await?;

    // 3. Migration pre-writes an older watched + favorited record onto deferred `movie:tmdb:{tmdb}`.
    let tmdb = unique_tmdb().to_string();
    let target_key = format!("movie:tmdb:{tmdb}");
    let older_ts = Utc::now() - ChronoDuration::days(1);
    emby_db::repo::playstate::merge_imported_user_data_batch(
        &pool,
        user_id,
        &[emby_db::repo::playstate::ImportedUserItemData {
            media_ref: emby_db::repo::user_data_key::ResolvedMediaRef::DeferredProviderKey {
                canonical_key: target_key.clone(),
                media_type: "Movie".into(),
                lookup_providers: vec![("tmdb".into(), tmdb.clone())],
                item_providers: vec![("tmdb".into(), tmdb.clone())],
                parent_index_number: None,
                index_number: None,
                index_number_end: None,
            },
            played: true,
            play_count: 5,
            playback_position_ticks: 0,
            is_favorite: true,
            last_played_date: Some(older_ts),
            rating: None,
            hide_from_resume: None,
        }],
    )
    .await?;

    // 4. Let the actual metadata write promote the provisional key and merge state atomically.
    emby_db::repo::items::update_metadata(
        &pool,
        movie_ver,
        &emby_db::repo::items::MediaItemUpdate {
            provider_ids: Some(json!({"Tmdb": tmdb})),
            ..Default::default()
        },
    )
    .await?;

    // 5. Final state MUST preserve manual Mark Unplayed (played=false, play_count=0, last_played_date=NULL)
    //    while merging is_favorite=true!
    let row: (bool, i32, i64, bool, Option<chrono::DateTime<Utc>>) = sqlx::query_as(
        "SELECT played, play_count, playback_position_ticks, is_favorite, last_played_date
           FROM user_item_data WHERE user_id = $1 AND content_id = $2",
    )
    .bind(user_id)
    .bind(content_for_alias(&pool, &target_key).await)
    .fetch_one(&pool)
    .await?;
    assert!(!row.0, "manual Mark Unplayed must keep played=false");
    assert_eq!(
        row.1, 0,
        "manual Mark Unplayed must NOT resurrect old play_count=5"
    );
    assert_eq!(row.2, 0);
    assert!(row.3, "is_favorite must still merge incrementally");
    assert_eq!(
        row.4, None,
        "manual Mark Unplayed must NOT resurrect old last_played_date"
    );
    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_emby_migration_cross_chunk_same_udk_preserves_max_play_count() -> anyhow::Result<()> {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let (admin_id, admin_token) =
        create_and_login_admin(&app, &pool, &format!("mig_chunk_{suffix}")).await;

    let shared_tmdb = unique_tmdb().to_string();
    let older_ts = (Utc::now() - ChronoDuration::days(10)).to_rfc3339();
    let newer_ts = (Utc::now() - ChronoDuration::days(1)).to_rfc3339();
    let src_uid = format!("src-chunk-u-{suffix}");
    let srv_id = format!("src-chunk-srv-{suffix}");

    // Build 260 items: 2 versions of `shared_tmdb` (older play_count=10, newer play_count=2)
    // plus 258 filler items so arbitrary HashMap order splits across 200-item chunks.
    let mut items_list = Vec::with_capacity(260);
    items_list.push(json!({
        "Id": "ver-newer",
        "Name": "SharedMovie Newer",
        "Type": "Movie",
        "ProviderIds": { "Tmdb": shared_tmdb },
        "UserData": {
            "Played": true,
            "PlayCount": 2,
            "PlaybackPositionTicks": 0,
            "LastPlayedDate": newer_ts
        }
    }));
    for i in 0..258 {
        items_list.push(json!({
            "Id": format!("filler-{i}"),
            "Name": format!("Filler {i}"),
            "Type": "Movie",
            "ProviderIds": { "Tmdb": format!("{}", 800_000_000 + i) },
            "UserData": { "Played": true, "PlayCount": 1, "LastPlayedDate": older_ts }
        }));
    }
    items_list.push(json!({
        "Id": "ver-older",
        "Name": "SharedMovie Older",
        "Type": "Movie",
        "ProviderIds": { "Tmdb": shared_tmdb },
        "UserData": {
            "Played": true,
            "PlayCount": 10,
            "PlaybackPositionTicks": 0,
            "LastPlayedDate": older_ts
        }
    }));
    let items_arc = Arc::new(items_list);

    let router = Router::new()
        .route(
            "/System/Info",
            get({
                let srv_id = srv_id.clone();
                move || {
                    let id = srv_id.clone();
                    async move { Json(json!({ "Id": id, "ServerName": "ChunkSrc", "Version": "4.10.3.0" })) }
                }
            }),
        )
        .route("/Library/VirtualFolders", get(|| async { Json(json!([])) }))
        .route(
            "/Users/Query",
            get({
                let src_uid = src_uid.clone();
                move || {
                    let src_uid = src_uid.clone();
                    async move {
                        Json(json!({
                            "Items": [{ "Id": src_uid, "Name": "U", "Policy": {}, "Configuration": {} }],
                            "TotalRecordCount": 1
                        }))
                    }
                }
            }),
        )
        .route(
            "/user_usage_stats/UserPlaylist",
            get(|| async { StatusCode::NOT_FOUND }),
        )
        .route(
            "/Users/{uid}/Items",
            get({
                let items_arc = Arc::clone(&items_arc);
                move |Query(q): Query<HashMap<String, String>>| {
                    let items_arc = Arc::clone(&items_arc);
                    async move {
                        if q.get("IsPlayed").map(String::as_str) == Some("true") {
                            let start: usize = q
                                .get("StartIndex")
                                .and_then(|v| v.parse().ok())
                                .unwrap_or(0);
                            let limit: usize = q
                                .get("Limit")
                                .and_then(|v| v.parse().ok())
                                .unwrap_or(250);
                            let slice: Vec<Value> = items_arc
                                .iter()
                                .skip(start)
                                .take(limit)
                                .cloned()
                                .collect();
                            return Json(json!({
                                "Items": slice,
                                "TotalRecordCount": items_arc.len()
                            }));
                        }
                        Json(json!({ "Items": [], "TotalRecordCount": 0 }))
                    }
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let mock_url = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    // Run 3 times in fresh user accounts (or once; check deterministic grouping across chunks):
    // Wait: because HashMap iteration is randomized per run, checking deterministic play_count == 10
    // across 3 isolated runs catches random chunk splits reliably!
    for run in 0..3 {
        let uid = if run == 0 {
            admin_id
        } else {
            emby_db::repo::users::insert(
                &pool,
                &format!("mig_chunk_u{run}_{suffix}"),
                "",
                &json!({ "IsAdministrator": false, "IsDisabled": false }),
                &json!({}),
            )
            .await?
        };
        let resp = app
            .post("/Linlang/Import/Emby")
            .header("X-Emby-Authorization", emby_auth_header(&admin_token))
            .json(&json!({
                "ServerUrl": mock_url,
                "ApiKey": "mock-key",
                "UserIds": [src_uid],
                "UserMappings": [{ "SourceUserId": src_uid, "TargetUserId": uid }],
                "ImportUserData": true
            }))
            .send()
            .await?;
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let job_id = resp.json::<Value>().await?["Id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("expected a string"))?
            .to_string();
        let job = wait_for_job_done(&app, &admin_token, &job_id).await;
        assert_eq!(job["State"], "Completed");

        let play_count: i32 = sqlx::query_scalar(
            "SELECT play_count FROM user_item_data WHERE user_id = $1 AND content_id = $2",
        )
        .bind(uid)
        .bind(content_for_alias(&pool, &format!("movie:tmdb:{shared_tmdb}")).await)
        .fetch_one(&pool)
        .await?;
        assert_eq!(
            play_count, 10,
            "run {run}: same-UDK versions split across 200-item chunks must preserve max play_count=10"
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_emby_migration_episode_child_provider_conflict_is_rejected() -> anyhow::Result<()> {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let (admin_id, admin_token) =
        create_and_login_admin(&app, &pool, &format!("mig_ep_conf_{suffix}")).await;

    let lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("EpConfLib_{suffix}"),
        "tvshows",
        &json!([format!("/tmp/ep_conf_{suffix}")]),
        &json!({}),
    )
    .await?;
    let series_tmdb = unique_tmdb().to_string();
    let local_ep_tmdb = unique_tmdb().to_string();
    let src_ep_tmdb = unique_tmdb().to_string();

    let series_id = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            library_id: lib_id,
            item_type: "Series".into(),
            name: "ConfShow".into(),
            sort_name: Some("confshow".into()),
            path: Some(format!("/tmp/ep_conf_{suffix}/ConfShow")),
            is_folder: true,
            ..Default::default()
        },
    )
    .await?;
    emby_db::repo::items::update_metadata(
        &pool,
        series_id,
        &emby_db::repo::items::MediaItemUpdate {
            provider_ids: Some(json!({ "Tmdb": series_tmdb })),
            ..Default::default()
        },
    )
    .await?;
    let season_id = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            library_id: lib_id,
            parent_id: Some(series_id),
            series_id: Some(series_id),
            item_type: "Season".into(),
            name: "Season 1".into(),
            sort_name: Some("season 1".into()),
            path: Some(format!("/tmp/ep_conf_{suffix}/ConfShow/Season 01")),
            is_folder: true,
            index_number: Some(1),
            ..Default::default()
        },
    )
    .await?;
    let local_ep_ver = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            library_id: lib_id,
            parent_id: Some(season_id),
            series_id: Some(series_id),
            season_id: Some(season_id),
            item_type: "Episode".into(),
            name: "Ep 1".into(),
            sort_name: Some("ep 1".into()),
            path: Some(format!("/tmp/ep_conf_{suffix}/ConfShow/S01E01.mkv")),
            parent_index_number: Some(1),
            index_number: Some(1),
            ..Default::default()
        },
    )
    .await?;
    emby_db::repo::items::update_metadata(
        &pool,
        local_ep_ver,
        &emby_db::repo::items::MediaItemUpdate {
            provider_ids: Some(json!({ "Tmdb": local_ep_tmdb })),
            ..Default::default()
        },
    )
    .await?;
    let local_ep_key = crate::common::content_for_version(&pool, local_ep_ver).await;

    // Source Emby has an Episode under the SAME Series Tmdb + S01E01,
    // but its own Episode Tmdb ID CONFLICTS with local_ep_ver's Episode Tmdb ID.
    let srv_id = format!("src-epc-srv-{suffix}");
    let src_uid = format!("src-epc-u-{suffix}");
    let s_tmdb = series_tmdb.clone();
    let e_tmdb = src_ep_tmdb.clone();
    let router = Router::new()
        .route(
            "/System/Info",
            get(move || {
                let id = srv_id.clone();
                async move { Json(json!({ "Id": id, "ServerName": "EpConfSrc", "Version": "4.10.3.0" })) }
            }),
        )
        .route("/Library/VirtualFolders", get(|| async { Json(json!([])) }))
        .route(
            "/Users/Query",
            get({
                let src_uid = src_uid.clone();
                move || {
                    let src_uid = src_uid.clone();
                    async move {
                        Json(json!({
                            "Items": [{ "Id": src_uid, "Name": "U", "Policy": {}, "Configuration": {} }],
                            "TotalRecordCount": 1
                        }))
                    }
                }
            }),
        )
        .route(
            "/user_usage_stats/UserPlaylist",
            get(|| async { StatusCode::NOT_FOUND }),
        )
        .route(
            "/Items",
            get(move || {
                let s_tmdb = s_tmdb.clone();
                async move {
                    Json(json!({
                        "Items": [{
                            "Id": "src-series-conf",
                            "Type": "Series",
                            "ProviderIds": { "Tmdb": s_tmdb }
                        }],
                        "TotalRecordCount": 1
                    }))
                }
            }),
        )
        .route(
            "/Users/{uid}/Items",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let e_tmdb = e_tmdb.clone();
                async move {
                    if q.get("IsPlayed").map(String::as_str) == Some("true") {
                        return Json(json!({
                            "Items": [{
                                "Id": "src-ep-conf",
                                "Name": "Conflicting Ep",
                                "Type": "Episode",
                                "SeriesId": "src-series-conf",
                                "ParentIndexNumber": 1,
                                "IndexNumber": 1,
                                "ProviderIds": { "Tmdb": e_tmdb },
                                "UserData": { "Played": true, "PlayCount": 3 }
                            }],
                            "TotalRecordCount": 1
                        }));
                    }
                    Json(json!({ "Items": [], "TotalRecordCount": 0 }))
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let mock_url = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let resp = app
        .post("/Linlang/Import/Emby")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ServerUrl": mock_url,
            "ApiKey": "mock-key",
            "UserIds": [src_uid],
            "UserMappings": [{ "SourceUserId": src_uid, "TargetUserId": admin_id }],
            "ImportUserData": true
        }))
        .send()
        .await?;
    assert_eq!(resp.status(), StatusCode::ACCEPTED);
    let job_id = resp.json::<Value>().await?["Id"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("expected a string"))?
        .to_string();
    let job = wait_for_job_done(&app, &admin_token, &job_id).await;
    assert_eq!(job["State"], "Completed");

    let wrongly_marked: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM user_item_data WHERE user_id = $1 AND content_id = $2",
    )
    .bind(admin_id)
    .bind(local_ep_key)
    .fetch_one(&pool)
    .await?;
    assert_eq!(
        wrongly_marked, 0,
        "episode with conflicting child Tmdb ID must NOT bind onto local episode"
    );
    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_emby_migration_local_version_concurrent_reidentify_conflict_skips()
-> anyhow::Result<()> {
    let _app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("ReIdLib_{suffix}"),
        "movies",
        &json!([format!("/tmp/reid_{suffix}")]),
        &json!({}),
    )
    .await?;
    let tmdb_100 = unique_tmdb().to_string();
    let tmdb_200 = unique_tmdb().to_string();

    // Local movie was concurrently re-identified from tmdb_100 -> tmdb_200 before DB lock.
    let movie_ver = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            library_id: lib_id,
            item_type: "Movie".into(),
            name: "ReidentifiedMovie".into(),
            sort_name: Some("reidentifiedmovie".into()),
            path: Some(format!("/tmp/reid_{suffix}/movie.mkv")),
            provider_ids: json!({ "Tmdb": tmdb_200 }),
            ..Default::default()
        },
    )
    .await?;

    // Checked reference expecting tmdb_100 MUST return None under lock instead of
    // writing tmdb_100's watch state onto tmdb_200; legitimate enrichment (same tmdb_200) succeeds.
    let tx = emby_db::begin_tx(&pool).await?;
    let resolved = emby_db::repo::user_data_key::resolve_media_refs_locked_in_tx(
        &tx,
        &[
            emby_db::repo::user_data_key::ResolvedMediaRef::local_checked(
                movie_ver,
                "Movie",
                vec![("tmdb".into(), tmdb_100)],
            ),
            emby_db::repo::user_data_key::ResolvedMediaRef::local_checked(
                movie_ver,
                "Movie",
                vec![("tmdb".into(), tmdb_200.clone())],
            ),
        ],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(resolved[0], None, "conflicting re-identify must skip");
    assert_eq!(
        resolved[1],
        Some(emby_db::repo::user_data_key::ResolvedLockedKey {
            content_id: crate::common::content_for_alias(&pool, &format!("movie:tmdb:{tmdb_200}"))
                .await,
            is_deferred: false,
        })
    );
    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_emby_migration_history_same_second_reversed_order_media_backfill_failed_library_summary_and_self_reject()
-> anyhow::Result<()> {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let (admin_id, admin_token) =
        create_and_login_admin(&app, &pool, &format!("mig_hist2_{suffix}")).await;

    // 1. Seed a local movie imported from `srv_id` + `src-hist-m1` so playback
    //    history import MUST backfill real `item_id`, `item_public_id`, and `entity_id`.
    let srv_id = format!("src-hist2-srv-{suffix}");
    let src_uid = format!("src-hist2-u-{suffix}");
    let lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("Hist2Lib_{suffix}"),
        "movies",
        &json!([format!("/tmp/hist2_{suffix}")]),
        &json!({}),
    )
    .await?;
    let local_movie_ver = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            library_id: lib_id,
            item_type: "Movie".into(),
            name: "Backfilled Movie".into(),
            sort_name: Some("backfilled movie".into()),
            path: Some(format!("/tmp/hist2_{suffix}/movie.mkv")),
            ..Default::default()
        },
    )
    .await?;
    let local_entity_id: i64 =
        sqlx::query_scalar("SELECT entity_id FROM media_versions WHERE id = $1")
            .bind(local_movie_ver)
            .fetch_one(&pool)
            .await?;
    sqlx::query(
        "UPDATE media_versions SET extra_data = jsonb_set(COALESCE(extra_data, '{}'::jsonb), '{LinlangEmbyImport}', $1::jsonb) WHERE id = $2",
    )
    .bind(json!({ "ServerId": srv_id, "ItemId": "src-hist-m1" }))
    .bind(local_movie_ver)
    .execute(&pool)
    .await?;

    let reverse_order = Arc::new(AtomicBool::new(false));
    let today_str = Local::now().format("%Y-%m-%d").to_string();
    let router = Router::new()
        .route(
            "/System/Info",
            get({
                let srv_id = srv_id.clone();
                move || {
                    let id = srv_id.clone();
                    async move { Json(json!({ "Id": id, "ServerName": "Hist2Src", "Version": "4.10.3.0" })) }
                }
            }),
        )
        .route(
            "/Library/VirtualFolders",
            get(|| async {
                Json(json!([{
                    "Id": "lib-broken",
                    "Name": "BrokenPathLib",
                    "CollectionType": "movies",
                    "ItemId": "lib-broken",
                    "Locations": ["/nonexistent/linlang/path/definitely_missing_xyz"]
                }]))
            }),
        )
        .route(
            "/Users/Query",
            get({
                let src_uid = src_uid.clone();
                move || {
                    let src_uid = src_uid.clone();
                    async move {
                        Json(json!({
                            "Items": [{ "Id": src_uid, "Name": "U", "Policy": {}, "Configuration": {} }],
                            "TotalRecordCount": 1
                        }))
                    }
                }
            }),
        )
        .route(
            "/user_usage_stats/type_filter_list",
            get(|| async { Json(json!(["Movie"])) }),
        )
        .route(
            "/user_usage_stats/UserPlaylist",
            get({
                let src_uid = src_uid.clone();
                let reverse_order = Arc::clone(&reverse_order);
                let today_str = today_str.clone();
                move || {
                    let src_uid = src_uid.clone();
                    let rev = reverse_order.load(Ordering::Relaxed);
                    let today_str = today_str.clone();
                    async move {
                        let durs = if rev { [90, 30] } else { [30, 90] };
                        Json(json!([
                            {
                                "date": today_str,
                                "time": "14:00:00",
                                "user_id": src_uid,
                                "item_id": "src-hist-m1",
                                "item_name": "Backfilled Movie",
                                "item_type": "Movie",
                                "client_name": "Emby Web",
                                "device_name": "Chrome",
                                "play_method": "DirectPlay",
                                "duration": durs[0]
                            },
                            {
                                "date": today_str,
                                "time": "14:00:00",
                                "user_id": src_uid,
                                "item_id": "src-hist-m1",
                                "item_name": "Backfilled Movie",
                                "item_type": "Movie",
                                "client_name": "Emby Web",
                                "device_name": "Chrome",
                                "play_method": "DirectPlay",
                                "duration": durs[1]
                            }
                        ]))
                    }
                }
            }),
        )
        .route(
            "/Users/{uid}/Items",
            get(|| async { Json(json!({ "Items": [], "TotalRecordCount": 0 })) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let mock_url = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    // Run 1: durations [30, 90] + broken-path library
    let resp1 = app
        .post("/Linlang/Import/Emby")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ServerUrl": mock_url,
            "ApiKey": "mock-key",
            "LibraryIds": ["lib-broken"],
            "UserIds": [src_uid],
            "UserMappings": [{ "SourceUserId": src_uid, "TargetUserId": admin_id }],
            "ImportPlaybackHistory": true,
            "PlaybackHistoryDays": 7
        }))
        .send()
        .await?;
    assert_eq!(resp1.status(), StatusCode::ACCEPTED);
    let job1 = wait_for_job_done(
        &app,
        &admin_token,
        resp1.json::<Value>().await?["Id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("expected a string"))?,
    )
    .await;
    // P2-6: Broken-path library MUST increment SummaryJson.Libraries.Failed == 1!
    assert_eq!(
        job1["SummaryJson"]["Libraries"]["Failed"].as_u64(),
        Some(1),
        "invalid library target path must increment SummaryJson.Libraries.Failed"
    );
    let failure = &job1["SummaryJson"]["Failures"][0];
    assert_eq!(failure["Stage"], "library");
    assert_eq!(failure["LibraryName"], "BrokenPathLib");
    assert_eq!(failure["ItemName"], "BrokenPathLib");
    assert_eq!(failure["ItemType"], "Library");
    assert!(
        failure["Error"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("expected a string"))?
            .contains("/nonexistent/linlang/path/definitely_missing_xyz")
    );

    // Run 2: same two events returned in REVERSED order [90, 30]
    reverse_order.store(true, Ordering::Relaxed);
    let resp2 = app
        .post("/Linlang/Import/Emby")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ServerUrl": mock_url,
            "ApiKey": "mock-key",
            "UserIds": [src_uid],
            "UserMappings": [{ "SourceUserId": src_uid, "TargetUserId": admin_id }],
            "ImportPlaybackHistory": true,
            "PlaybackHistoryDays": 7
        }))
        .send()
        .await?;
    assert_eq!(resp2.status(), StatusCode::ACCEPTED);
    let _ = wait_for_job_done(
        &app,
        &admin_token,
        resp2.json::<Value>().await?["Id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("expected a string"))?,
    )
    .await;

    // P2-2 + P2-8: Total duration MUST remain 120 (not inflated to 180) AND real media IDs MUST be backfilled!
    let rows: Vec<(i32, Option<i64>, Option<i64>)> = sqlx::query_as(
        "SELECT play_duration_secs, item_id, entity_id
           FROM playback_activity
          WHERE user_id = $1 AND source_import_key LIKE 'emby-pr:%' AND item_name = 'Backfilled Movie'
          ORDER BY play_duration_secs ASC",
    )
    .bind(admin_id)
    .fetch_all(&pool)
    .await?;
    assert_eq!(rows.len(), 2);
    let total_dur: i32 = rows.iter().map(|r| r.0).sum();
    assert_eq!(
        total_dur, 120,
        "reversed-order same-second events must remain idempotent (30+90=120, not 90+90=180)"
    );
    for (_, item_id, entity_id) in &rows {
        assert_eq!(*item_id, Some(local_movie_ver));
        assert_eq!(*entity_id, Some(local_entity_id));
    }

    // 2. Self-migration guard: source ServerId == Linlang's own ServerId MUST fail cleanly!
    let self_info: Value = app.get("/System/Info/Public").send().await?.json().await?;
    let self_server_id = self_info["Id"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("expected a string"))?
        .to_string();
    let self_router = Router::new()
        .route(
            "/System/Info",
            get(move || {
                let id = self_server_id.clone();
                async move { Json(json!({ "Id": id, "ServerName": "Self", "Version": "4.10.3.0" })) }
            }),
        )
        .route("/Library/VirtualFolders", get(|| async { Json(json!([])) }))
        .route(
            "/Users/Query",
            get(|| async { Json(json!({ "Items": [], "TotalRecordCount": 0 })) }),
        )
        .route(
            "/user_usage_stats/type_filter_list",
            get(|| async { StatusCode::NOT_FOUND }),
        );
    let self_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let self_mock_url = format!("http://{}", self_listener.local_addr()?);
    tokio::spawn(async move {
        let _ = axum::serve(self_listener, self_router).await;
    });
    let self_resp = app
        .post("/Linlang/Import/Emby")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ServerUrl": self_mock_url,
            "ApiKey": "mock-key",
            "ImportAllUsers": true
        }))
        .send()
        .await?;
    assert_eq!(self_resp.status(), StatusCode::ACCEPTED);
    let self_job = wait_for_job_done(
        &app,
        &admin_token,
        self_resp.json::<Value>().await?["Id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("expected a string"))?,
    )
    .await;
    assert_eq!(self_job["State"], "Failed");
    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_emby_migration_direct_episode_id_and_emby_import_index_usage() -> anyhow::Result<()> {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let (admin_id, admin_token) =
        create_and_login_admin(&app, &pool, &format!("mig_direp_{suffix}")).await;

    // 1. Verify PostgreSQL planner uses `media_entities_emby_import_idx`
    //    for `version_candidates_by_emby_import`'s query on an isolated DB with
    //    deterministic planner statistics (avoiding shared-DB tie-breaks under
    //    parallel integration tests).
    {
        let isolated_name = format!("linlang_emby_idx_{}_test", Uuid::new_v4().simple());
        let mut isolated_url = reqwest::Url::parse(&crate::common::test_database_url())?;
        isolated_url.set_path(&isolated_name);
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE DATABASE {isolated_name}"
        )))
        .execute(&pool)
        .await?;

        let check_result = tokio::spawn(async move {
            let iso_pool = emby_db::pool::create_pool(isolated_url.as_str(), 2)
                .await
                .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
            emby_db::pool::run_migrations(&iso_pool)
                .await
                .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
            let iso_lib = emby_db::repo::libraries::insert(
                &iso_pool,
                "IdxCheckLib",
                "movies",
                &json!(["/tmp/idx-check"]),
                &json!({}),
            )
            .await
            .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
            for i in 0..100 {
                let mut row = crate::common::empty_media_insert(
                    format!("IdxCheckMovie_{i}"),
                    "Movie",
                    iso_lib,
                );
                row.path = Some(format!("/tmp/idx-check/movie_{i}.mkv"));
                row.extra_data = json!({
                    "LinlangEmbyImport": {
                        "ServerId": "srv-idx-check",
                        "ItemId": format!("item-{i}"),
                    }
                });
                emby_db::repo::items::insert(&iso_pool, &row)
                    .await
                    .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
            }
            sqlx::query("ANALYZE media_entities")
                .execute(&iso_pool)
                .await
                .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
            let mut explain_tx = iso_pool
                .begin()
                .await
                .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
            sqlx::query("SET LOCAL enable_seqscan = off")
                .execute(&mut *explain_tx)
                .await
                .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
            sqlx::query("SET LOCAL enable_bitmapscan = off")
                .execute(&mut *explain_tx)
                .await
                .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
            let plan_rows: Vec<(String,)> = sqlx::query_as(
                r#"EXPLAIN SELECT e.extra_data->'LinlangEmbyImport'->>'ItemId' AS source_item_id,
                                  e.primary_version_id AS version_id
                             FROM media_entities e
                            WHERE e.primary_version_id IS NOT NULL
                              AND e.extra_data->'LinlangEmbyImport'->>'ServerId' = $1
                              AND e.extra_data->'LinlangEmbyImport'->>'ItemId' = ANY($2)"#,
            )
            .bind("srv-idx-check")
            .bind(vec!["item-1".to_string()])
            .fetch_all(&mut *explain_tx)
            .await
            .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
            explain_tx
                .rollback()
                .await
                .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
            let plan_text: String = plan_rows
                .into_iter()
                .map(|(line,)| line)
                .collect::<Vec<_>>()
                .join("\n");
            assert!(
                plan_text.contains("media_entities_emby_import_idx"),
                "PostgreSQL planner must use media_entities_emby_import_idx, got:\n{plan_text}"
            );
        })
        .await;

        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP DATABASE IF EXISTS {isolated_name} WITH (FORCE)"
        )))
        .execute(&pool)
        .await?;
        if let Err(error) = check_result {
            std::panic::resume_unwind(error.into_panic());
        }
    }

    // 2. Seed local Series + Season 1 + Episode S01E01 carrying BOTH parent Series Tmdb
    //    and direct Episode Tmdb (synced via update_metadata into media_entity_provider_ids).
    let lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("DirEpLib_{suffix}"),
        "tvshows",
        &json!([format!("/tmp/direp_{suffix}")]),
        &json!({}),
    )
    .await?;
    let series_tmdb = unique_tmdb().to_string();
    let ep_tmdb = unique_tmdb().to_string();

    let series_id = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            library_id: lib_id,
            item_type: "Series".into(),
            name: "DirShow".into(),
            sort_name: Some("dirshow".into()),
            path: Some(format!("/tmp/direp_{suffix}/DirShow")),
            is_folder: true,
            ..Default::default()
        },
    )
    .await?;
    emby_db::repo::items::update_metadata(
        &pool,
        series_id,
        &emby_db::repo::items::MediaItemUpdate {
            provider_ids: Some(json!({ "Tmdb": series_tmdb })),
            ..Default::default()
        },
    )
    .await?;
    let season_id = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            library_id: lib_id,
            parent_id: Some(series_id),
            series_id: Some(series_id),
            item_type: "Season".into(),
            name: "Season 1".into(),
            sort_name: Some("season 1".into()),
            path: Some(format!("/tmp/direp_{suffix}/DirShow/Season 01")),
            is_folder: true,
            index_number: Some(1),
            ..Default::default()
        },
    )
    .await?;
    let ep_ver = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            library_id: lib_id,
            parent_id: Some(season_id),
            series_id: Some(series_id),
            season_id: Some(season_id),
            item_type: "Episode".into(),
            name: "Pilot".into(),
            sort_name: Some("pilot".into()),
            path: Some(format!("/tmp/direp_{suffix}/DirShow/Season 01/S01E01.mkv")),
            parent_index_number: Some(1),
            index_number: Some(1),
            ..Default::default()
        },
    )
    .await?;
    emby_db::repo::items::update_metadata(
        &pool,
        ep_ver,
        &emby_db::repo::items::MediaItemUpdate {
            provider_ids: Some(json!({ "Tmdb": ep_tmdb })),
            ..Default::default()
        },
    )
    .await?;
    let local_ep_key = crate::common::content_for_version(&pool, ep_ver).await;
    let episode_alias = format!("episode:tmdb:{series_tmdb}:s1:e1");
    assert_eq!(
        local_ep_key,
        crate::common::content_for_alias(&pool, &episode_alias).await
    );

    // A local match that lands after initial resolution must bind to the
    // selected local key, and still satisfy the source coordinates.
    use emby_db::repo::user_data_key::{
        ResolvedLockedKey, ResolvedMediaRef, resolve_media_refs_locked_in_tx,
    };
    let direct = |number| ResolvedMediaRef::DeferredProviderKey {
        canonical_key: format!("episode:tmdb_id:{ep_tmdb}"),
        media_type: "Episode".into(),
        lookup_providers: vec![],
        item_providers: vec![("tmdb".into(), ep_tmdb.clone())],
        parent_index_number: Some(1),
        index_number: Some(number),
        index_number_end: None,
    };
    let by_series = ResolvedMediaRef::DeferredProviderKey {
        canonical_key: episode_alias,
        media_type: "Episode".into(),
        lookup_providers: vec![("tmdb".into(), series_tmdb.clone())],
        item_providers: vec![],
        parent_index_number: Some(1),
        index_number: Some(1),
        index_number_end: None,
    };
    let tx = emby_db::begin_tx(&pool).await?;
    let resolved = resolve_media_refs_locked_in_tx(&tx, &[direct(1), direct(2), by_series]).await?;
    tx.commit().await?;
    let local = Some(ResolvedLockedKey {
        content_id: local_ep_key,
        is_deferred: false,
    });
    assert_eq!(resolved, vec![local.clone(), None, local]);

    // Source Emby returns this Episode WITHOUT `SeriesId`, carrying only its own Episode Tmdb ID.
    let srv_id = format!("src-direp-srv-{suffix}");
    let src_uid = format!("src-direp-u-{suffix}");
    let ep_tmdb_clone = ep_tmdb.clone();
    let router = Router::new()
        .route(
            "/System/Info",
            get(move || {
                let id = srv_id.clone();
                async move { Json(json!({ "Id": id, "ServerName": "DirEpSrc", "Version": "4.10.3.0" })) }
            }),
        )
        .route("/Library/VirtualFolders", get(|| async { Json(json!([])) }))
        .route(
            "/Users/Query",
            get({
                let src_uid = src_uid.clone();
                move || {
                    let src_uid = src_uid.clone();
                    async move {
                        Json(json!({
                            "Items": [{ "Id": src_uid, "Name": "U", "Policy": {}, "Configuration": {} }],
                            "TotalRecordCount": 1
                        }))
                    }
                }
            }),
        )
        .route(
            "/user_usage_stats/type_filter_list",
            get(|| async { StatusCode::NOT_FOUND }),
        )
        .route(
            "/Users/{uid}/Items",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let ep_tmdb_clone = ep_tmdb_clone.clone();
                async move {
                    if q.get("IsPlayed").map(String::as_str) == Some("true") {
                        return Json(json!({
                            "Items": [{
                                "Id": "src-ep-direct",
                                "Name": "Pilot",
                                "Type": "Episode",
                                "ParentIndexNumber": 1,
                                "IndexNumber": 1,
                                "ProviderIds": { "Tmdb": ep_tmdb_clone },
                                "UserData": { "Played": true, "PlayCount": 2 }
                            }],
                            "TotalRecordCount": 1
                        }));
                    }
                    Json(json!({ "Items": [], "TotalRecordCount": 0 }))
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let mock_url = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let resp = app
        .post("/Linlang/Import/Emby")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ServerUrl": mock_url,
            "ApiKey": "mock-key",
            "UserIds": [src_uid],
            "UserMappings": [{ "SourceUserId": src_uid, "TargetUserId": admin_id }],
            "ImportUserData": true
        }))
        .send()
        .await?;
    assert_eq!(resp.status(), StatusCode::ACCEPTED);
    let job = wait_for_job_done(
        &app,
        &admin_token,
        resp.json::<Value>().await?["Id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("expected a string"))?,
    )
    .await;
    assert_eq!(job["State"], "Completed");

    let matched_on_canonical: Option<(bool, i32)> = sqlx::query_as(
        "SELECT played, play_count FROM user_item_data WHERE user_id = $1 AND content_id = $2",
    )
    .bind(admin_id)
    .bind(local_ep_key)
    .fetch_optional(&pool)
    .await?;
    assert_eq!(
        matched_on_canonical,
        Some((true, 2)),
        "episode without SeriesId must match local episode via direct Episode Tmdb ID instead of writing orphaned episode:tmdb_id key"
    );
    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_emby_migration_playlist_replace_history_backfill_conflict_collection_fail_summary_and_concurrent_upgrade()
-> anyhow::Result<()> {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let (admin_id, admin_token) =
        create_and_login_admin(&app, &pool, &format!("mig_mut_{suffix}")).await;
    let other_user_id = emby_db::repo::users::insert(
        &pool,
        &format!("mig_mut_other_{suffix}"),
        "",
        &json!({ "IsAdministrator": false, "IsDisabled": false }),
        &json!({}),
    )
    .await?;

    let srv_id = format!("src-mut-srv-{suffix}");
    let src_uid = format!("src-mut-u-{suffix}");
    let lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("MutLib_{suffix}"),
        "movies",
        &json!([format!("/tmp/mut_{suffix}")]),
        &json!({}),
    )
    .await?;

    // Seed two movies for playlist replace test
    let tmdb1 = unique_tmdb().to_string();
    let tmdb2 = unique_tmdb().to_string();
    let m1 = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            library_id: lib_id,
            item_type: "Movie".into(),
            name: "PlMovie1".into(),
            sort_name: Some("plmovie1".into()),
            path: Some(format!("/tmp/mut_{suffix}/m1.mkv")),
            ..Default::default()
        },
    )
    .await?;
    emby_db::repo::items::update_metadata(
        &pool,
        m1,
        &emby_db::repo::items::MediaItemUpdate {
            provider_ids: Some(json!({ "Tmdb": tmdb1 })),
            ..Default::default()
        },
    )
    .await?;
    let m2 = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            library_id: lib_id,
            item_type: "Movie".into(),
            name: "PlMovie2".into(),
            sort_name: Some("plmovie2".into()),
            path: Some(format!("/tmp/mut_{suffix}/m2.mkv")),
            ..Default::default()
        },
    )
    .await?;
    emby_db::repo::items::update_metadata(
        &pool,
        m2,
        &emby_db::repo::items::MediaItemUpdate {
            provider_ids: Some(json!({ "Tmdb": tmdb2 })),
            ..Default::default()
        },
    )
    .await?;

    // Pre-create imported playlist with 4 locally modified entries [m1, m2, m1, m2]
    let pl_outcome = emby_db::repo::playlists::upsert_imported_with_refs(
        &pool,
        admin_id,
        &srv_id,
        "pl-replace",
        "ReplaceMe",
        Some("Video"),
        &[
            emby_db::repo::user_data_key::ResolvedMediaRef::local(m1),
            emby_db::repo::user_data_key::ResolvedMediaRef::local(m2),
            emby_db::repo::user_data_key::ResolvedMediaRef::local(m1),
            emby_db::repo::user_data_key::ResolvedMediaRef::local(m2),
        ],
        true,
        false,
    )
    .await?;
    let pl_id = match pl_outcome {
        emby_db::repo::playlists::PlaylistUpsertOutcome::Created { id, .. } => id,
        other => panic!("expected Created, got {other:?}"),
    };

    let today_str = Local::now().format("%Y-%m-%d").to_string();
    let router = Router::new()
        .route(
            "/System/Info",
            get({
                let srv_id = srv_id.clone();
                move || {
                    let id = srv_id.clone();
                    async move { Json(json!({ "Id": id, "ServerName": "MutSrc", "Version": "4.10.3.0" })) }
                }
            }),
        )
        .route(
            "/Library/VirtualFolders",
            get(|| async {
                Json(json!([{
                    "Id": "lib-box-fail",
                    "ItemId": "lib-box-fail",
                    "Name": "BrokenBoxSets",
                    "CollectionType": "boxsets",
                    "Locations": []
                }]))
            }),
        )
        .route(
            "/Items",
            get(|Query(q): Query<HashMap<String, String>>| async move {
                if q.get("ParentId").map(String::as_str) == Some("lib-box-fail") {
                    return StatusCode::INTERNAL_SERVER_ERROR.into_response();
                }
                Json(json!({ "Items": [], "TotalRecordCount": 0 })).into_response()
            }),
        )
        .route(
            "/Users/Query",
            get({
                let src_uid = src_uid.clone();
                move || {
                    let src_uid = src_uid.clone();
                    async move {
                        Json(json!({
                            "Items": [{ "Id": src_uid, "Name": "U", "Policy": {}, "Configuration": {} }],
                            "TotalRecordCount": 1
                        }))
                    }
                }
            }),
        )
        .route(
            "/user_usage_stats/type_filter_list",
            get(|| async { Json(json!(["Movie"])) }),
        )
        .route(
            "/user_usage_stats/UserPlaylist",
            get({
                let src_uid = src_uid.clone();
                let today_str = today_str.clone();
                move || {
                    let src_uid = src_uid.clone();
                    let today_str = today_str.clone();
                    async move {
                        Json(json!([{
                            "date": today_str,
                            "time": "16:30:00",
                            "user_id": src_uid,
                            "item_id": "src-late-m1",
                            "item_name": "Late Backfill Film",
                            "item_type": "Movie",
                            "duration": 240
                        }]))
                    }
                }
            }),
        )
        .route(
            "/Users/{uid}/Items",
            get(|Query(q): Query<HashMap<String, String>>| async move {
                if q.get("IncludeItemTypes").map(String::as_str) == Some("Playlist") {
                    return Json(json!({
                        "Items": [{ "Id": "pl-replace", "Name": "ReplaceMe", "MediaType": "Video" }],
                        "TotalRecordCount": 1
                    }));
                }
                Json(json!({ "Items": [], "TotalRecordCount": 0 }))
            }),
        )
        .route(
            "/Playlists/{pid}/Items",
            get({
                let tmdb1 = tmdb1.clone();
                let tmdb2 = tmdb2.clone();
                move || {
                    let t1 = tmdb1.clone();
                    let t2 = tmdb2.clone();
                    async move {
                        Json(json!({
                            "Items": [
                                { "Id": "src-m1", "PlaylistItemId": "p1", "Type": "Movie", "ProviderIds": { "Tmdb": t1 } },
                                { "Id": "src-m2", "PlaylistItemId": "p2", "Type": "Movie", "ProviderIds": { "Tmdb": t2 } },
                                { "Id": "src-m1", "PlaylistItemId": "p3", "Type": "Movie", "ProviderIds": { "Tmdb": t1 } }
                            ],
                            "TotalRecordCount": 3
                        }))
                    }
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let mock_url = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    // Run 1:
    // - Happy-path ReplaceExistingPlaylists: true replaces 4-item playlist -> 3 items [m1, m2, m1]
    // - Imports playback history BEFORE `src-late-m1` exists locally (item_id = NULL)
    // - Broken collection library increments SummaryJson.Libraries.Failed & Collections.Failed
    let r1 = app
        .post("/Linlang/Import/Emby")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ServerUrl": mock_url,
            "ApiKey": "mock-key",
            "LibraryIds": ["lib-box-fail"],
            "UserIds": [src_uid],
            "UserMappings": [{ "SourceUserId": src_uid, "TargetUserId": admin_id }],
            "ImportPlaylists": true,
            "ReplaceExistingPlaylists": true,
            "ImportPlaybackHistory": true,
            "PlaybackHistoryDays": 7
        }))
        .send()
        .await?;
    assert_eq!(r1.status(), StatusCode::ACCEPTED);
    let job1 = wait_for_job_done(
        &app,
        &admin_token,
        r1.json::<Value>().await?["Id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("expected a string"))?,
    )
    .await;

    // Verify Bug #7: failed collection library reflected in SummaryJson
    assert_eq!(
        job1["SummaryJson"]["Libraries"]["Failed"].as_u64(),
        Some(1),
        "failed collection library must increment SummaryJson.Libraries.Failed"
    );
    assert_eq!(
        job1["SummaryJson"]["Collections"]["Failed"].as_u64(),
        Some(1),
        "collection page HTTP 500 must increment SummaryJson.Collections.Failed"
    );
    let failure = &job1["SummaryJson"]["Failures"][0];
    assert_eq!(failure["Stage"], "collection");
    assert_eq!(failure["LibraryName"], "BrokenBoxSets");
    assert_eq!(failure["ItemName"], "BrokenBoxSets");
    assert_eq!(failure["ItemType"], "CollectionLibrary");

    // Verify happy-path playlist replacement (4 -> 3 items in exact order [tmdb1, tmdb2, tmdb1])
    let pl_keys: Vec<i64> = sqlx::query_scalar(
        "SELECT content_id FROM playlist_items WHERE playlist_id = $1 ORDER BY sort_order ASC",
    )
    .bind(pl_id)
    .fetch_all(&pool)
    .await?;
    assert_eq!(
        pl_keys,
        vec![
            content_for_alias(&pool, &format!("movie:tmdb:{tmdb1}")).await,
            content_for_alias(&pool, &format!("movie:tmdb:{tmdb2}")).await,
            content_for_alias(&pool, &format!("movie:tmdb:{tmdb1}")).await,
        ]
    );

    // Verify history row initially has item_id IS NULL
    let before_backfill: (Option<i64>, Option<i64>) = sqlx::query_as(
        "SELECT item_id, entity_id FROM playback_activity
          WHERE user_id = $1 AND item_name = 'Late Backfill Film'",
    )
    .bind(admin_id)
    .fetch_one(&pool)
    .await?;
    assert_eq!(before_backfill.0, None);
    assert_eq!(before_backfill.1, None);

    // Now seed local movie matching `src-late-m1` and re-run history import -> verifies DO UPDATE backfill!
    let late_ver = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            library_id: lib_id,
            item_type: "Movie".into(),
            name: "Late Backfill Film".into(),
            sort_name: Some("late backfill film".into()),
            path: Some(format!("/tmp/mut_{suffix}/late.mkv")),
            ..Default::default()
        },
    )
    .await?;
    let late_entity_id: i64 =
        sqlx::query_scalar("SELECT entity_id FROM media_versions WHERE id = $1")
            .bind(late_ver)
            .fetch_one(&pool)
            .await?;
    sqlx::query(
        "UPDATE media_versions SET extra_data = jsonb_set(COALESCE(extra_data, '{}'::jsonb), '{LinlangEmbyImport}', $1::jsonb) WHERE id = $2",
    )
    .bind(json!({ "ServerId": srv_id, "ItemId": "src-late-m1" }))
    .bind(late_ver)
    .execute(&pool)
    .await?;

    let r2 = app
        .post("/Linlang/Import/Emby")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ServerUrl": mock_url,
            "ApiKey": "mock-key",
            "UserIds": [src_uid],
            "UserMappings": [{ "SourceUserId": src_uid, "TargetUserId": admin_id }],
            "ImportPlaybackHistory": true,
            "PlaybackHistoryDays": 7
        }))
        .send()
        .await?;
    assert_eq!(r2.status(), StatusCode::ACCEPTED);
    let _ = wait_for_job_done(
        &app,
        &admin_token,
        r2.json::<Value>().await?["Id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("expected a string"))?,
    )
    .await;

    let after_backfill: (Option<i64>, Option<i64>) = sqlx::query_as(
        "SELECT item_id, entity_id FROM playback_activity
          WHERE user_id = $1 AND item_name = 'Late Backfill Film'",
    )
    .bind(admin_id)
    .fetch_one(&pool)
    .await?;
    assert_eq!(after_backfill.0, Some(late_ver));
    assert_eq!(after_backfill.1, Some(late_entity_id));

    // Run 3: map the SAME source user to `other_user_id` -> cross-user conflict MUST skip without stealing admin_id's row!
    let r3 = app
        .post("/Linlang/Import/Emby")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ServerUrl": mock_url,
            "ApiKey": "mock-key",
            "UserIds": [src_uid],
            "UserMappings": [{ "SourceUserId": src_uid, "TargetUserId": other_user_id }],
            "ImportPlaybackHistory": true,
            "PlaybackHistoryDays": 7
        }))
        .send()
        .await?;
    assert_eq!(r3.status(), StatusCode::ACCEPTED);
    let job3 = wait_for_job_done(
        &app,
        &admin_token,
        r3.json::<Value>().await?["Id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("expected a string"))?,
    )
    .await;
    assert_eq!(
        job3["SummaryJson"]["PlaybackHistory"]["Skipped"].as_u64(),
        Some(1)
    );
    let other_hist_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM playback_activity WHERE user_id = $1 AND item_name = 'Late Backfill Film'",
    )
    .bind(other_user_id)
    .fetch_one(&pool)
    .await?;
    assert_eq!(other_hist_count, 0);

    // Concurrent race: `merge_imported_user_data_batch` (with hide_from_resume=Some(true))
    // racing an identity enrichment on the same version.
    let race_tmdb = unique_tmdb().to_string();
    let race_ver = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            library_id: lib_id,
            item_type: "Movie".into(),
            name: "RaceFilm".into(),
            sort_name: Some("racefilm".into()),
            path: Some(format!("/tmp/mut_{suffix}/race.mkv")),
            ..Default::default()
        },
    )
    .await?;
    let race_old_key = crate::common::content_for_version(&pool, race_ver).await;
    let race_update = emby_db::repo::items::MediaItemUpdate {
        provider_ids: Some(json!({ "Tmdb": race_tmdb })),
        ..Default::default()
    };
    let race_batch = [emby_db::repo::playstate::ImportedUserItemData {
        media_ref: emby_db::repo::user_data_key::ResolvedMediaRef::local(race_ver),
        played: true,
        play_count: 1,
        playback_position_ticks: 0,
        is_favorite: true,
        last_played_date: Some(Utc::now()),
        rating: None,
        hide_from_resume: Some(true),
    }];
    let (res_upgrade, res_merge) = tokio::join!(
        emby_db::repo::items::update_metadata(&pool, race_ver, &race_update),
        emby_db::repo::playstate::merge_imported_user_data_batch(&pool, admin_id, &race_batch)
    );
    res_upgrade?;
    res_merge?;

    let race_canonical = content_for_alias(&pool, &format!("movie:tmdb:{race_tmdb}")).await;
    let race_row: (bool, bool, bool) = sqlx::query_as(
        "SELECT played, is_favorite, hide_from_resume FROM user_item_data WHERE user_id = $1 AND content_id = $2",
    )
    .bind(admin_id)
    .bind(race_canonical)
    .fetch_one(&pool)
    .await?;
    assert_eq!(race_row, (true, true, true));
    assert_eq!(
        race_canonical, race_old_key,
        "adding the first alias must preserve the original content ID"
    );
    assert_eq!(
        crate::common::content_for_version(&pool, race_ver).await,
        race_canonical
    );
    Ok(())
}

/// End-to-end verification of two high-risk migration boundaries:
/// 1. Restricted guest user whose source Emby `VirtualFolders.Guid` uses
///    hyphenated uppercase GUIDs while `User.Policy.EnabledFolders` uses
///    32-char compact lowercase GUIDs — after enabling the imported guest,
///    real `/Users/{id}/Views` and `/Users/{id}/Items` MUST expose only the
///    permitted library and hide the restricted one.
/// 2. Existing collection preservation when a re-run hits HTTP 500 on
///    collection members OR encounters an unresolved member alongside a
///    resolved member (asserting both DB preservation and `SummaryJson`).
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn test_emby_migration_guest_library_visibility_with_hyphenated_guid_and_collection_failure_preservation()
-> anyhow::Result<()> {
    let pool = test_pool().await;
    let suffix = &Uuid::new_v4().simple().to_string()[..8];

    let tmp_root = std::env::temp_dir().join(format!("linlang_mig_vis_{suffix}"));
    let movie_dir = tmp_root.join("movies");
    let tv_dir = tmp_root.join("tv");
    std::fs::create_dir_all(&movie_dir)?;
    std::fs::create_dir_all(tv_dir.join("Restricted Show/Season 1"))?;
    let movie_file = movie_dir.join("Visible Film (2024).mkv");
    let ep_file = tv_dir.join("Restricted Show/Season 1/Restricted Show - S01E01.mkv");
    std::fs::write(&movie_file, b"movie")?;
    std::fs::write(&ep_file, b"episode")?;

    let app = TestApp::spawn().await;
    let (admin_id, admin_token) =
        create_and_login_admin(&app, &pool, &format!("mig_vis_admin_{suffix}")).await;
    let _ = admin_id;

    let srv_id = format!("srv-vis-{suffix}");
    let movie_tmdb = unique_tmdb().to_string();
    let series_tmdb = unique_tmdb().to_string();
    let movies_guid_hyphen = Uuid::new_v4().hyphenated().to_string().to_uppercase();
    let movies_guid_compact = Uuid::parse_str(&movies_guid_hyphen)?.simple().to_string();
    let tv_guid_hyphen = Uuid::new_v4().hyphenated().to_string().to_uppercase();
    let tv_guid_compact = Uuid::parse_str(&tv_guid_hyphen)?.simple().to_string();
    let guest_name = format!("mig_vis_guest_{suffix}");
    let guest_src_id = format!("src-guest-{suffix}");

    let col_mode = Arc::new(AtomicI32::new(0)); // 0 = ok, 1 = HTTP 500, 2 = unresolved member
    let col_mode_router = Arc::clone(&col_mode);

    let srv_id_c = srv_id.clone();
    let movie_dir_s = movie_dir.to_string_lossy().into_owned();
    let tv_dir_s = tv_dir.to_string_lossy().into_owned();
    let movie_file_s = movie_file.to_string_lossy().into_owned();
    let ep_file_s = ep_file.to_string_lossy().into_owned();
    let movies_guid_hyphen_c = movies_guid_hyphen.clone();
    let tv_guid_hyphen_c = tv_guid_hyphen.clone();
    let movies_guid_compact_c = movies_guid_compact.clone();
    let tv_guid_compact_c = tv_guid_compact.clone();
    let guest_src_id_c = guest_src_id.clone();
    let guest_name_c = guest_name.clone();
    let movie_tmdb_c = movie_tmdb.clone();
    let series_tmdb_c = series_tmdb.clone();

    let mock_router = Router::new()
        .route(
            "/System/Info",
            get(move || {
                let srv_id = srv_id_c.clone();
                async move {
                    Json(json!({
                        "ServerName": "VisEmby",
                        "Version": "4.9.1.0",
                        "Id": srv_id
                    }))
                }
            }),
        )
        .route(
            "/Library/VirtualFolders",
            get(move || {
                let movie_dir = movie_dir_s.clone();
                let tv_dir = tv_dir_s.clone();
                let mg = movies_guid_hyphen_c.clone();
                let tg = tv_guid_hyphen_c.clone();
                async move {
                    Json(json!([
                        {
                            "Id": "lib-movies",
                            "Guid": mg,
                            "ItemId": "lib-movies",
                            "Name": "AllowedMovies",
                            "CollectionType": "movies",
                            "Locations": [movie_dir],
                            "LibraryOptions": {}
                        },
                        {
                            "Id": "lib-tv",
                            "Guid": tg,
                            "ItemId": "lib-tv",
                            "Name": "SecretTV",
                            "CollectionType": "tvshows",
                            "Locations": [tv_dir],
                            "LibraryOptions": {}
                        },
                        {
                            "Id": "lib-boxsets",
                            "Guid": "guid-boxsets-vis",
                            "ItemId": "lib-boxsets",
                            "Name": "Collections",
                            "CollectionType": "boxsets",
                            "Locations": [],
                            "LibraryOptions": {}
                        }
                    ]))
                }
            }),
        )
        .route(
            "/Users/Query",
            get(move || {
                let gid = guest_src_id_c.clone();
                let gname = guest_name_c.clone();
                let mg = movies_guid_compact_c.clone();
                let tg = tv_guid_compact_c.clone();
                async move {
                    Json(json!({
                        "Items": [{
                            "Id": gid,
                            "Name": gname,
                            "HasPassword": false,
                            "Policy": {
                                "IsAdministrator": false,
                                "EnableAllFolders": false,
                                "EnabledFolders": [mg],
                                "BlockedMediaFolders": [tg, "LegacyTag"]
                            },
                            "Configuration": {
                                "OrderedViews": [mg]
                            }
                        }],
                        "TotalRecordCount": 1
                    }))
                }
            }),
        )
        .route(
            "/Items",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let movie_file = movie_file_s.clone();
                let ep_file = ep_file_s.clone();
                let movie_tmdb = movie_tmdb_c.clone();
                let series_tmdb = series_tmdb_c.clone();
                let col_mode = Arc::clone(&col_mode_router);
                async move {
                    let parent = q.get("ParentId").map(String::as_str).unwrap_or("");
                    let include = q.get("IncludeItemTypes").map(String::as_str).unwrap_or("");
                    if parent == "lib-movies" && include.contains("Movie") {
                        return Json(json!({
                            "Items": [{
                                "Id": "src-vis-m1",
                                "Name": "Visible Film",
                                "Type": "Movie",
                                "Path": movie_file,
                                "ProviderIds": { "Tmdb": movie_tmdb }
                            }],
                            "TotalRecordCount": 1
                        }))
                        .into_response();
                    }
                    if parent == "lib-tv" && include.contains("Episode") {
                        return Json(json!({
                            "Items": [{
                                "Id": "src-vis-ep1",
                                "Name": "Secret Pilot",
                                "Type": "Episode",
                                "SeriesId": "src-vis-s1",
                                "ParentId": "src-vis-sn1",
                                "ParentIndexNumber": 1,
                                "IndexNumber": 1,
                                "Path": ep_file,
                                "ProviderIds": {}
                            }],
                            "TotalRecordCount": 1
                        }))
                        .into_response();
                    }
                    if parent == "lib-tv" && include.contains("Series") {
                        return Json(json!({
                            "Items": [{
                                "Id": "src-vis-s1",
                                "Name": "Restricted Show",
                                "Type": "Series",
                                "ProviderIds": { "Tmdb": series_tmdb }
                            }],
                            "TotalRecordCount": 1
                        }))
                        .into_response();
                    }
                    if parent == "lib-boxsets" && include == "BoxSet" {
                        return Json(json!({
                            "Items": [{
                                "Id": "src-vis-col1",
                                "Name": "Curated Saga",
                                "Type": "BoxSet",
                                "ProviderIds": {}
                            }],
                            "TotalRecordCount": 1
                        }))
                        .into_response();
                    }
                    if parent == "src-vis-col1" {
                        match col_mode.load(Ordering::SeqCst) {
                            1 => {
                                return (
                                    StatusCode::INTERNAL_SERVER_ERROR,
                                    "upstream collection member failure",
                                )
                                    .into_response();
                            }
                            2 => {
                                return Json(json!({
                                    "Items": [
                                        {
                                            "Id": "src-vis-m1",
                                            "Name": "Visible Film",
                                            "Type": "Movie",
                                            "Path": movie_file,
                                            "ProviderIds": { "Tmdb": movie_tmdb }
                                        },
                                        {
                                            "Id": "src-vis-unmatched",
                                            "Name": "Missing Home Video",
                                            "Type": "Movie",
                                            "Path": "/unmapped/missing.mkv",
                                            "ProviderIds": {}
                                        }
                                    ],
                                    "TotalRecordCount": 2
                                }))
                                .into_response();
                            }
                            _ => {
                                return Json(json!({
                                    "Items": [{
                                        "Id": "src-vis-m1",
                                        "Name": "Visible Film",
                                        "Type": "Movie",
                                        "Path": movie_file,
                                        "ProviderIds": { "Tmdb": movie_tmdb }
                                    }],
                                    "TotalRecordCount": 1
                                }))
                                .into_response();
                            }
                        }
                    }
                    Json(json!({ "Items": [], "TotalRecordCount": 0 })).into_response()
                }
            }),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let mock_url = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move {
        axum::serve(listener, mock_router)
            .await
            .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
    });

    // Run 1: Import both libraries, collection, and restricted guest user.
    let resp = app
        .post("/Linlang/Import/Emby")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ServerUrl": mock_url,
            "ApiKey": "mock-key",
            "ImportAllLibraries": true,
            "ImportAllUsers": true
        }))
        .send()
        .await?;
    assert_eq!(resp.status(), StatusCode::ACCEPTED);
    let job1 = wait_for_job_done(
        &app,
        &admin_token,
        resp.json::<Value>().await?["Id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("expected a string"))?,
    )
    .await;
    assert_eq!(job1["State"], "Completed", "job1: {job1}");

    // Enable the imported guest user with an empty password so we can log in
    // and exercise REAL library-visibility routes (`/Views` and `/Items`).
    let guest_row = emby_db::repo::users::get_by_name(&pool, &guest_name)
        .await?
        .ok_or_else(|| anyhow::anyhow!("guest user must be imported"))?;
    let mut guest_policy = guest_row.policy.clone();
    guest_policy["IsDisabled"] = json!(false);
    emby_db::repo::users::update_policy(&pool, guest_row.id, &guest_policy).await?;
    {
        let tx = emby_db::begin_tx(&pool).await?;
        emby_db::repo::users::change_password_tx(&tx, guest_row.id, None, "", None).await?;
        tx.commit().await?;
    }

    let login = app
        .post("/Users/AuthenticateByName")
        .header(
            "X-Emby-Authorization",
            r#"MediaBrowser Client="GuestApp", Device="Dev", DeviceId="guest-vis-dev", Version="1.0""#,
        )
        .json(&json!({ "Username": guest_name, "Pw": "" }))
        .send()
        .await?;
    assert_eq!(login.status(), StatusCode::OK);
    let guest_token = login.json::<Value>().await?["AccessToken"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("expected a string"))?
        .to_string();

    let views_body: Value = app
        .get_auth(&format!("/Users/{}/Views", guest_row.id), &guest_token)
        .send()
        .await?
        .json()
        .await?;
    let view_names: Vec<&str> = views_body["Items"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("expected an array"))?
        .iter()
        .filter_map(|v| v["Name"].as_str())
        .collect();
    assert!(
        view_names.contains(&"AllowedMovies"),
        "guest MUST see AllowedMovies after GUID format normalization; got views: {view_names:?}"
    );
    assert!(
        !view_names.contains(&"SecretTV"),
        "guest MUST NOT see restricted SecretTV library; got views: {view_names:?}"
    );

    let items_body: Value = app
        .get_auth(
            &format!(
                "/Users/{}/Items?Recursive=true&IncludeItemTypes=Movie,Series",
                guest_row.id
            ),
            &guest_token,
        )
        .send()
        .await?
        .json()
        .await?;
    let visible_names: Vec<&str> = items_body["Items"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("expected an array"))?
        .iter()
        .filter_map(|v| v["Name"].as_str())
        .collect();
    assert_eq!(
        visible_names,
        vec!["Visible Film"],
        "guest browse MUST return only the permitted library's items"
    );

    // Verify collection was created with 1 member.
    let col_id: i64 = sqlx::query_scalar(
        "SELECT id FROM collections WHERE source_server_id = $1 AND source_item_id = $2",
    )
    .bind(&srv_id)
    .bind("src-vis-col1")
    .fetch_optional(&pool)
    .await?
    .ok_or_else(|| anyhow::anyhow!("collection must exist"))?;
    let count_before: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM collection_items WHERE collection_id = $1")
            .bind(col_id)
            .fetch_one(&pool)
            .await?;
    assert_eq!(count_before, 1);

    // Run 2: Collection members endpoint returns HTTP 500 -> existing members preserved & Failed == 1.
    col_mode.store(1, Ordering::SeqCst);
    let r2 = app
        .post("/Linlang/Import/Emby")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ServerUrl": mock_url,
            "ApiKey": "mock-key",
            "LibraryIds": ["lib-boxsets"]
        }))
        .send()
        .await?;
    assert_eq!(r2.status(), StatusCode::ACCEPTED);
    let job2 = wait_for_job_done(
        &app,
        &admin_token,
        r2.json::<Value>().await?["Id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("expected a string"))?,
    )
    .await;
    assert_eq!(
        job2["SummaryJson"]["Collections"]["Failed"].as_u64(),
        Some(1)
    );
    let failure = &job2["SummaryJson"]["Failures"][0];
    assert_eq!(failure["Stage"], "collection");
    assert_eq!(failure["LibraryName"], "Collections");
    assert_eq!(failure["ItemName"], "Curated Saga");
    assert_eq!(failure["ItemType"], "BoxSet");
    let count_after_500: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM collection_items WHERE collection_id = $1")
            .bind(col_id)
            .fetch_one(&pool)
            .await?;
    assert_eq!(
        count_after_500, 1,
        "HTTP 500 on collection members MUST preserve existing collection items"
    );

    // Run 3: Collection members has 1 resolved + 1 unresolved -> existing members preserved & Skipped == 1.
    col_mode.store(2, Ordering::SeqCst);
    let r3 = app
        .post("/Linlang/Import/Emby")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ServerUrl": mock_url,
            "ApiKey": "mock-key",
            "LibraryIds": ["lib-boxsets"]
        }))
        .send()
        .await?;
    assert_eq!(r3.status(), StatusCode::ACCEPTED);
    let job3 = wait_for_job_done(
        &app,
        &admin_token,
        r3.json::<Value>().await?["Id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("expected a string"))?,
    )
    .await;
    assert_eq!(
        job3["SummaryJson"]["Collections"]["Skipped"].as_u64(),
        Some(1)
    );
    let count_after_unmatched: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM collection_items WHERE collection_id = $1")
            .bind(col_id)
            .fetch_one(&pool)
            .await?;
    assert_eq!(
        count_after_unmatched, 1,
        "unresolved collection member MUST preserve existing collection items"
    );

    let _ = std::fs::remove_dir_all(&tmp_root);
    Ok(())
}

/// Regression test for cross-provider / unscraped multi-version chunk boundary:
/// When two source Emby versions resolve to physical versions of the SAME local
/// movie entity (sharing one `entity.content_id`), one carrying `Tmdb` and
/// the other either unscraped (`{}`) or carrying only `Imdb`, separating them
/// across a 200-item batch boundary MUST NOT split them into separate batches
/// and lose the higher equal-timestamp `play_count`.
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn test_emby_migration_cross_chunk_cross_provider_and_unscraped_multiversion_merge()
-> anyhow::Result<()> {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = &Uuid::new_v4().simple().to_string()[..8];
    let (admin_id, admin_token) =
        create_and_login_admin(&app, &pool, &format!("mig_xprov_admin_{suffix}")).await;

    let lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("CrossProvLib_{suffix}"),
        "movies",
        &json!([format!("/tmp/xprov_{suffix}")]),
        &json!({}),
    )
    .await?;

    // Entity 1: Tmdb + unscraped sibling physical version sharing one entity_id.
    let tmdb_a = unique_tmdb().to_string();
    let path_a1 = format!("/tmp/xprov_{suffix}/movie_a_1080p.mkv");
    let path_a2 = format!("/tmp/xprov_{suffix}/movie_a_4k.mkv");
    let ver_a1 = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            library_id: lib_id,
            item_type: "Movie".into(),
            name: "MultiVer A".into(),
            sort_name: Some("multiver a".into()),
            path: Some(path_a1.clone()),
            ..Default::default()
        },
    )
    .await?;
    emby_db::repo::items::update_metadata(
        &pool,
        ver_a1,
        &emby_db::repo::items::MediaItemUpdate {
            provider_ids: Some(json!({ "Tmdb": tmdb_a })),
            ..Default::default()
        },
    )
    .await?;
    let ver_a2 = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            library_id: lib_id,
            item_type: "Movie".into(),
            name: "MultiVer A".into(),
            sort_name: Some("multiver a".into()),
            path: Some(path_a2.clone()),
            ..Default::default()
        },
    )
    .await?;
    emby_db::repo::items::merge_versions_into_primary(&pool, ver_a1, &[ver_a2]).await?;

    // Entity 2: Tmdb (9...) + Imdb (tt9...) on local entity; source sends one Imdb-only item
    // (`k:movie:imdb:...`, sorts BEFORE `8...` fillers -> batch 1) and one Tmdb-only item
    // (`k:movie:tmdb:9...`, sorts AFTER `8...` fillers -> batch 2).
    let tmdb_b = (900_000_000u64 + (Uuid::new_v4().as_u128() % 90_000_000) as u64).to_string();
    let imdb_b = format!("tt9{}", &unique_tmdb().to_string()[..7]);
    let path_b1 = format!("/tmp/xprov_{suffix}/movie_b_1080p.mkv");
    let path_b2 = format!("/tmp/xprov_{suffix}/movie_b_4k.mkv");
    let ver_b1 = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            library_id: lib_id,
            item_type: "Movie".into(),
            name: "MultiVer B".into(),
            sort_name: Some("multiver b".into()),
            path: Some(path_b1.clone()),
            ..Default::default()
        },
    )
    .await?;
    emby_db::repo::items::update_metadata(
        &pool,
        ver_b1,
        &emby_db::repo::items::MediaItemUpdate {
            provider_ids: Some(json!({ "Tmdb": tmdb_b, "Imdb": imdb_b })),
            ..Default::default()
        },
    )
    .await?;
    let ver_b2 = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            library_id: lib_id,
            item_type: "Movie".into(),
            name: "MultiVer B".into(),
            sort_name: Some("multiver b".into()),
            path: Some(path_b2.clone()),
            ..Default::default()
        },
    )
    .await?;
    emby_db::repo::items::merge_versions_into_primary(&pool, ver_b1, &[ver_b2]).await?;

    let srv_id = format!("srv-xprov-{suffix}");
    let src_uid = format!("src-xprov-u1-{suffix}");
    let shared_ts = "2025-07-01T12:00:00Z";

    // Build 210 filler deferred items whose canonical keys (`k:movie:tmdb:999...`)
    // sort strictly between `k:movie:imdb:tt9...` / `k:movie:tmdb:7...` and `v:<uuid>`,
    // forcing A1/A2 and B1/B2 into DIFFERENT 200-item batches unless grouped by
    // the resolved local `entity.content_id`.
    let mut played_items = Vec::new();
    played_items.push(json!({
        "Id": "a-001",
        "Name": "MultiVer A (Tmdb)",
        "Type": "Movie",
        "Path": path_a1,
        "ProviderIds": { "Tmdb": tmdb_a },
        "UserData": { "Played": true, "PlayCount": 1, "LastPlayedDate": shared_ts }
    }));
    played_items.push(json!({
        "Id": "a-002",
        "Name": "MultiVer A (Unscraped)",
        "Type": "Movie",
        "Path": path_a2,
        "ProviderIds": {},
        "UserData": { "Played": true, "PlayCount": 7, "LastPlayedDate": shared_ts }
    }));
    played_items.push(json!({
        "Id": "b-001",
        "Name": "MultiVer B (Tmdb)",
        "Type": "Movie",
        "Path": path_b1,
        "ProviderIds": { "Tmdb": tmdb_b },
        "UserData": { "Played": true, "PlayCount": 9, "LastPlayedDate": shared_ts }
    }));
    played_items.push(json!({
        "Id": "b-002",
        "Name": "MultiVer B (Imdb only)",
        "Type": "Movie",
        "Path": path_b2,
        "ProviderIds": { "Imdb": imdb_b },
        "UserData": { "Played": true, "PlayCount": 2, "LastPlayedDate": shared_ts }
    }));
    let filler_base = 800_000_000u64 + (Uuid::new_v4().as_u128() % 90_000_000) as u64;
    for i in 0..210u64 {
        played_items.push(json!({
            "Id": format!("f-{i:04}"),
            "Name": format!("Filler {i}"),
            "Type": "Movie",
            "ProviderIds": { "Tmdb": (filler_base + i).to_string() },
            "UserData": { "Played": true, "PlayCount": 1, "LastPlayedDate": shared_ts }
        }));
    }
    let played_items = Arc::new(played_items);
    let srv_id_c = srv_id.clone();
    let src_uid_c = src_uid.clone();

    let mock_router = Router::new()
        .route(
            "/System/Info",
            get(move || {
                let srv_id = srv_id_c.clone();
                async move {
                    Json(json!({
                        "ServerName": "XProvEmby",
                        "Version": "4.9.1.0",
                        "Id": srv_id
                    }))
                }
            }),
        )
        .route("/Library/VirtualFolders", get(|| async { Json(json!([])) }))
        .route(
            "/Users/Query",
            get(move || {
                let uid = src_uid_c.clone();
                async move {
                    Json(json!({
                        "Items": [{
                            "Id": uid,
                            "Name": "XProvUser",
                            "HasPassword": false,
                            "Policy": {},
                            "Configuration": {}
                        }],
                        "TotalRecordCount": 1
                    }))
                }
            }),
        )
        .route(
            "/Users/{uid}/Items",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let items = Arc::clone(&played_items);
                async move {
                    if q.get("IsPlayed").map(String::as_str) != Some("true") {
                        return Json(json!({ "Items": [], "TotalRecordCount": 0 }));
                    }
                    let start: usize = q
                        .get("StartIndex")
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(0);
                    let limit: usize = q.get("Limit").and_then(|v| v.parse().ok()).unwrap_or(250);
                    let slice = items
                        .iter()
                        .skip(start)
                        .take(limit)
                        .cloned()
                        .collect::<Vec<_>>();
                    Json(json!({
                        "Items": slice,
                        "TotalRecordCount": items.len()
                    }))
                }
            }),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let mock_url = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move {
        axum::serve(listener, mock_router)
            .await
            .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
    });

    let resp = app
        .post("/Linlang/Import/Emby")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ServerUrl": mock_url,
            "ApiKey": "mock-key",
            "UserIds": [src_uid],
            "UserMappings": [{ "SourceUserId": src_uid, "TargetUserId": admin_id }],
            "ImportUserData": true
        }))
        .send()
        .await?;
    assert_eq!(resp.status(), StatusCode::ACCEPTED);
    let job = wait_for_job_done(
        &app,
        &admin_token,
        resp.json::<Value>().await?["Id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("expected a string"))?,
    )
    .await;
    assert_eq!(job["State"], "Completed", "job: {job}");

    let row_a = emby_db::repo::playstate::get(&pool, admin_id, ver_a1)
        .await?
        .ok_or_else(|| anyhow::anyhow!("MultiVer A watch state must exist"))?;
    assert_eq!(
        row_a.play_count, 7,
        "unscraped second physical version sharing local entity_id MUST aggregate in the same batch as Tmdb version"
    );

    let row_b = emby_db::repo::playstate::get(&pool, admin_id, ver_b1)
        .await?
        .ok_or_else(|| anyhow::anyhow!("MultiVer B watch state must exist"))?;
    assert_eq!(
        row_b.play_count, 9,
        "Imdb-only second physical version sharing local entity_id MUST aggregate in the same batch as Tmdb version"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn test_emby_direct_migration_without_scanner_skips_ghosts_and_supports_cancel()
-> anyhow::Result<()> {
    let pool = test_pool().await;
    let suffix = &Uuid::new_v4().simple().to_string()[..8];
    let root = std::env::temp_dir().join(format!("linlang-direct-mig-{suffix}"));
    let movie_dir = root.join("movies");
    let tv_dir = root.join("tv");
    std::fs::create_dir_all(movie_dir.join("Direct Film (2024)"))?;
    std::fs::create_dir_all(movie_dir.join("Strm Film (2024)"))?;
    std::fs::create_dir_all(tv_dir.join("Direct Show/Season 00"))?;
    std::fs::create_dir_all(tv_dir.join("Direct Show/Season 01"))?;

    let m1080 = movie_dir.join("Direct Film (2024)/Direct Film 1080p.mkv");
    let m4k = movie_dir.join("Direct Film (2024)/Direct Film 4K.mkv");
    let mstrm = movie_dir.join("Strm Film (2024)/Strm Film.strm");
    let ep0 = tv_dir.join("Direct Show/Season 00/Direct Show S00E01.mkv");
    let ep1 = tv_dir.join("Direct Show/Season 01/Direct Show S01E01.mkv");
    std::fs::write(&m1080, b"1080p")?;
    std::fs::write(&m4k, b"4k")?;
    std::fs::write(&mstrm, b"https://cdn.example.test/strm-film.mkv\n")?;
    std::fs::write(&ep0, b"special")?;
    std::fs::write(&ep1, b"ep1")?;

    // Direct migration works without a pre-scan.
    let app = TestApp::spawn().await;
    let (admin_id, admin_token) =
        create_and_login_admin(&app, &pool, &format!("direct_mig_admin_{suffix}")).await;
    let (_, regular_token, _) = app
        .create_and_login_user(&pool, &format!("direct_mig_user_{suffix}"), false)
        .await;

    let srv_id = format!("srv-direct-{suffix}");
    let movie_tmdb = unique_tmdb().to_string();
    let movie_imdb = format!("tt{}", unique_tmdb());
    let strm_tmdb = unique_tmdb().to_string();
    let series_tmdb = unique_tmdb().to_string();
    let actor_tmdb = unique_tmdb().to_string();
    // Seed pre-existing IMDb watch history to prove `insert_migrated_item`
    // upgrades alias keys (`movie:imdb:*` -> `movie:tmdb:*`) on fresh insert.
    sqlx::query(
        r#"INSERT INTO user_item_data (user_id, content_id, played, play_count, is_favorite)
           VALUES ($1, $2, TRUE, 4, TRUE)"#,
    )
    .bind(admin_id)
    .bind(seed_deferred_content(&pool, "Movie", &format!("movie:imdb:{movie_imdb}")).await)
    .execute(&pool)
    .await?;
    // Valid 1x1 transparent PNG (67 bytes).
    let tiny_png: Vec<u8> = vec![
        0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D, 0x49, 0x48, 0x44,
        0x52, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x06, 0x00, 0x00, 0x00, 0x1F,
        0x15, 0xC4, 0x89, 0x00, 0x00, 0x00, 0x0A, 0x49, 0x44, 0x41, 0x54, 0x78, 0x9C, 0x63, 0x00,
        0x01, 0x00, 0x00, 0x05, 0x00, 0x01, 0x0D, 0x0A, 0x2D, 0xB4, 0x00, 0x00, 0x00, 0x00, 0x49,
        0x45, 0x4E, 0x44, 0xAE, 0x42, 0x60, 0x82,
    ];

    let stall_items = Arc::new(AtomicBool::new(false));
    let entered_stall = Arc::new(tokio::sync::Notify::new());
    let release_stall = Arc::new(tokio::sync::Notify::new());
    let stall_images = Arc::new(AtomicBool::new(false));
    let entered_image_stall = Arc::new(tokio::sync::Notify::new());
    let release_image_stall = Arc::new(tokio::sync::Notify::new());

    let movie_dir_s = movie_dir.to_string_lossy().into_owned();
    let tv_dir_s = tv_dir.to_string_lossy().into_owned();
    let m1080_s = m1080.to_string_lossy().into_owned();
    let m4k_s = m4k.to_string_lossy().into_owned();
    let mstrm_s = mstrm.to_string_lossy().into_owned();
    let ghost_movie_s = movie_dir
        .join("Ghost Film/Ghost.mkv")
        .to_string_lossy()
        .into_owned();
    let ep0_s = ep0.to_string_lossy().into_owned();
    let ep1_s = ep1.to_string_lossy().into_owned();
    let ghost_ep_s = tv_dir
        .join("Ghost Show/Season 01/Ghost S01E01.mkv")
        .to_string_lossy()
        .into_owned();

    let srv_c = srv_id.clone();
    let movie_dir_c = movie_dir_s.clone();
    let tv_dir_c = tv_dir_s.clone();
    let movie_tmdb_c = movie_tmdb.clone();
    let movie_imdb_c = movie_imdb.clone();
    let strm_tmdb_c = strm_tmdb.clone();
    let series_tmdb_c = series_tmdb.clone();
    let actor_tmdb_c = actor_tmdb.clone();
    let m1080_c = m1080_s.clone();
    let m4k_c = m4k_s.clone();
    let mstrm_c = mstrm_s.clone();
    let ghost_movie_c = ghost_movie_s.clone();
    let ep0_c = ep0_s.clone();
    let ep1_c = ep1_s.clone();
    let ghost_ep_c = ghost_ep_s.clone();
    let png_c = tiny_png.clone();
    let stall_c = Arc::clone(&stall_items);
    let entered_c = Arc::clone(&entered_stall);
    let release_c = Arc::clone(&release_stall);
    let stall_img_c = Arc::clone(&stall_images);
    let entered_img_c = Arc::clone(&entered_image_stall);
    let release_img_c = Arc::clone(&release_image_stall);

    let mock_router = Router::new()
        .route(
            "/System/Info",
            get(move || {
                let srv = srv_c.clone();
                async move {
                    Json(json!({ "ServerName": "DirectEmby", "Version": "4.9.1.0", "Id": srv }))
                }
            }),
        )
        .route(
            "/Library/VirtualFolders",
            get(move || {
                let md = movie_dir_c.clone();
                let td = tv_dir_c.clone();
                async move {
                    Json(json!([
                        {
                            "Id": "lib-movies",
                            "ItemId": "lib-movies",
                            "Name": "Direct Movies",
                            "CollectionType": "movies",
                            "Locations": [md],
                            "LibraryOptions": {}
                        },
                        {
                            "Id": "lib-tv",
                            "ItemId": "lib-tv",
                            "Name": "Direct TV",
                            "CollectionType": "tvshows",
                            "Locations": [td],
                            "LibraryOptions": {}
                        }
                    ]))
                }
            }),
        )
        .route(
            "/Users/Query",
            get(|| async { Json(json!({ "Items": [], "TotalRecordCount": 0 })) }),
        )
        .route(
            "/user_usage_stats/type_filter_list",
            get(|| async { StatusCode::NOT_FOUND }),
        )
        .route(
            "/Items/{id}/Images/{image_type}",
            get({
                let png = png_c.clone();
                let stall_img = Arc::clone(&stall_img_c);
                let entered_img = Arc::clone(&entered_img_c);
                let release_img = Arc::clone(&release_img_c);
                move |AxumPath((id, _image_type)): AxumPath<(String, String)>| {
                    let png = png.clone();
                    let stall_img = Arc::clone(&stall_img);
                    let entered_img = Arc::clone(&entered_img);
                    let release_img = Arc::clone(&release_img);
                    async move {
                        if id == "m-1080" && stall_img.load(Ordering::SeqCst) {
                            entered_img.notify_one();
                            release_img.notified().await;
                        }
                        (
                            StatusCode::OK,
                            [(axum::http::header::CONTENT_TYPE, "image/png")],
                            png,
                        )
                    }
                }
            }),
        )
        .route(
            "/Items/{id}/Images/{image_type}/{index}",
            get(move || {
                let png = png_c.clone();
                async move {
                    (
                        StatusCode::OK,
                        [(axum::http::header::CONTENT_TYPE, "image/png")],
                        png,
                    )
                }
            }),
        )
        .route(
            "/Items",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let poster_tag = if stall_img_c.load(Ordering::SeqCst) { "m-changed" } else { "m-poster" };
                let movie_tmdb = movie_tmdb_c.clone();
                let movie_imdb = movie_imdb_c.clone();
                let strm_tmdb = strm_tmdb_c.clone();
                let series_tmdb = series_tmdb_c.clone();
                let actor_tmdb = actor_tmdb_c.clone();
                let m1080 = m1080_c.clone();
                let m4k = m4k_c.clone();
                let mstrm = mstrm_c.clone();
                let ghost_movie = ghost_movie_c.clone();
                let ep0 = ep0_c.clone();
                let ep1 = ep1_c.clone();
                let ghost_ep = ghost_ep_c.clone();
                let stall = Arc::clone(&stall_c);
                let entered = Arc::clone(&entered_c);
                let release = Arc::clone(&release_c);
                async move {
                    if stall.load(Ordering::SeqCst) {
                        entered.notify_one();
                        release.notified().await;
                    }
                    if let Some(ids) = q.get("Ids") {
                        if ids.contains("p-actor-1") {
                            return Json(json!({
                                "Items": [{
                                    "Id": "p-actor-1",
                                    "Name": "Direct Actor",
                                    "ProviderIds": { "Tmdb": actor_tmdb },
                                    "ImageTags": { "Primary": "actor-img" },
                                    "Overview": "Famous actor"
                                }],
                                "TotalRecordCount": 1
                            }));
                        }
                        return Json(json!({ "Items": [], "TotalRecordCount": 0 }));
                    }
                    let parent_id = q.get("ParentId").map(String::as_str).unwrap_or("");
                    let include_types = q.get("IncludeItemTypes").map(String::as_str).unwrap_or("");
                    if parent_id == "lib-movies" {
                        if include_types.contains("Movie") {
                            assert_eq!(q.get("GroupItems").map(String::as_str), Some("false"));
                            let items = vec![
                                json!({
                                    "Id": "m-1080",
                                    "Name": "Direct Film",
                                    "Type": "Movie",
                                    "ProductionYear": 2024,
                                    "Path": m1080,
                                    "ProviderIds": { "Tmdb": movie_tmdb, "Imdb": movie_imdb },
                                    "ImageTags": { "Primary": poster_tag },
                                    "People": [{ "Id": "p-actor-1", "Name": "Direct Actor", "Type": "Actor", "Role": "Lead" }],
                                    "MediaSources": [{
                                        "Id": "emby-src-1",
                                        "Path": m1080,
                                        "Container": "mkv",
                                        "Size": 4_000_000_000i64,
                                        "Bitrate": 8_000_000,
                                        "RunTimeTicks": 60_000_000_000i64,
                                        "MediaStreams": [
                                            { "Index": 0, "Type": "Video", "Codec": "hevc", "Width": 1920, "Height": 1080 },
                                            { "Index": 1, "Type": "Audio", "Codec": "aac" }
                                        ]
                                    }],
                                    "Chapters": [{ "StartPositionTicks": 0, "Name": "Intro", "ImagePath": "/emby-private/ch0.jpg" }]
                                }),
                                json!({
                                    "Id": "m-4k",
                                    "Name": "Direct Film",
                                    "Type": "Movie",
                                    "ProductionYear": 2024,
                                    "Path": m4k,
                                    "ProviderIds": { "Tmdb": movie_tmdb },
                                    "MediaSources": [{
                                        "Id": "emby-src-2",
                                        "Path": m4k,
                                        "Container": "mkv",
                                        "Size": 12_000_000_000i64,
                                        "Bitrate": 24_000_000,
                                        "RunTimeTicks": 60_000_000_000i64,
                                        "MediaStreams": [
                                            { "Index": 0, "Type": "Video", "Codec": "hevc", "Width": 3840, "Height": 2160 },
                                            { "Index": 1, "Type": "Audio", "Codec": "eac3" }
                                        ]
                                    }]
                                }),
                                json!({
                                    "Id": "m-strm",
                                    "Name": "Strm Film",
                                    "Type": "Movie",
                                    "ProductionYear": 2024,
                                    "Path": mstrm,
                                    "ProviderIds": { "Tmdb": strm_tmdb }
                                }),
                                json!({
                                    "Id": "m-ghost",
                                    "Name": "Ghost Film",
                                    "Type": "Movie",
                                    "Path": ghost_movie,
                                    "ProviderIds": { "Tmdb": "9999991" }
                                }),
                            ];
                            return Json(json!({ "Items": items, "TotalRecordCount": 4 }));
                        }
                    } else if parent_id == "lib-tv" {
                        if include_types.contains("Episode") {
                            let items = vec![
                                json!({
                                    "Id": "ep-0",
                                    "Name": "Special",
                                    "Type": "Episode",
                                    "SeriesId": "tv-series-1",
                                    "SeriesName": "Direct Show",
                                    "ParentId": "tv-s0",
                                    "ParentIndexNumber": 0,
                                    "IndexNumber": 1,
                                    "Path": ep0,
                                    "RunTimeTicks": 15_000_000_000i64,
                                    "ProviderIds": {}
                                }),
                                json!({
                                    "Id": "ep-1",
                                    "Name": "Pilot",
                                    "Type": "Episode",
                                    "SeriesId": "tv-series-1",
                                    "SeriesName": "Direct Show",
                                    "ParentId": "tv-s1",
                                    "ParentIndexNumber": 1,
                                    "IndexNumber": 1,
                                    "Path": ep1,
                                    "RunTimeTicks": 25_000_000_000i64,
                                    "ProviderIds": {},
                                    "People": [{ "Id": "p-actor-1", "Name": "Direct Actor", "Type": "Actor", "Role": "Guest" }],
                                    "MediaSources": [{
                                        "Id": "emby-ep1",
                                        "Path": ep1,
                                        "Container": "mkv",
                                        "Size": 1_500_000_000i64,
                                        "Bitrate": 5_000_000,
                                        "RunTimeTicks": 25_000_000_000i64,
                                        "MediaStreams": [
                                            { "Index": 0, "Type": "Video", "Codec": "h264", "Width": 1920, "Height": 1080 },
                                            { "Index": 1, "Type": "Audio", "Codec": "aac" }
                                        ]
                                    }],
                                    "Chapters": [{ "StartPositionTicks": 1_000_000_000i64, "Name": "Opening", "MarkerType": "IntroStart" }]
                                }),
                                json!({
                                    "Id": "ep-ghost",
                                    "Name": "Ghost Ep",
                                    "Type": "Episode",
                                    "SeriesId": "tv-series-ghost",
                                    "SeriesName": "Ghost Show",
                                    "ParentId": "tv-ghost-s1",
                                    "ParentIndexNumber": 1,
                                    "IndexNumber": 1,
                                    "Path": ghost_ep,
                                    "ProviderIds": {}
                                }),
                            ];
                            return Json(json!({ "Items": items, "TotalRecordCount": 3 }));
                        }
                        if include_types.contains("Series") {
                            let items = vec![
                                json!({
                                    "Id": "tv-series-1",
                                    "Name": "Direct Show",
                                    "Type": "Series",
                                    "Overview": "Direct show overview",
                                    "ProviderIds": { "Tmdb": series_tmdb },
                                    "ImageTags": { "Primary": "s-poster" }
                                }),
                                json!({
                                    "Id": "tv-s0",
                                    "Name": "Specials",
                                    "Type": "Season",
                                    "SeriesId": "tv-series-1",
                                    "IndexNumber": 0,
                                    "ProviderIds": {}
                                }),
                                json!({
                                    "Id": "tv-s1",
                                    "Name": "Season 1",
                                    "Type": "Season",
                                    "SeriesId": "tv-series-1",
                                    "IndexNumber": 1,
                                    "ProviderIds": {}
                                }),
                                json!({
                                    "Id": "tv-series-ghost",
                                    "Name": "Ghost Show",
                                    "Type": "Series",
                                    "ProviderIds": { "Tmdb": "9999992" }
                                }),
                            ];
                            return Json(json!({ "Items": items, "TotalRecordCount": 4 }));
                        }
                    }
                    Json(json!({ "Items": [], "TotalRecordCount": 0 }))
                }
            }),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let mock_url = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move {
        axum::serve(listener, mock_router)
            .await
            .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
    });

    let actor_key = format!("tmdb-person-{actor_tmdb}");
    let actors = emby_db::repo::people::upsert_stubs(
        &pool,
        &[emby_db::repo::people::PersonStub {
            identity_key: actor_key.clone(),
            name: "Direct Actor".into(),
            provider_ids: json!({"Tmdb":actor_tmdb}),
            image_url: Some("https://example.invalid/original.jpg".into()),
        }],
    )
    .await?;
    assert!(actors[0].image_path.is_none() && actors[0].image_url.is_some());

    // 1. Direct incremental migration WITHOUT any scanner!
    let start_resp = app
        .post("/Linlang/Import/Emby")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ServerUrl": mock_url,
            "ApiKey": "mock-key",
            "ExpectedServerId": srv_id,
            "LibraryIds": ["lib-movies", "lib-tv"]
        }))
        .send()
        .await?;
    assert_eq!(start_resp.status(), StatusCode::ACCEPTED);
    let job_id = start_resp.json::<Value>().await?["Id"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("expected a string"))?
        .to_owned();
    let job = wait_for_job_done(&app, &admin_token, &job_id).await;
    assert_eq!(job["State"], "Completed", "direct migration failed: {job}");
    assert_eq!(job["Failed"], 0, "unexpected failures: {job}");
    assert!(
        job["Skipped"].as_i64().unwrap_or(0) >= 3,
        "ghost movie + ghost episode + ghost series must be skipped: {job}"
    );

    // Multi-version movies share ONE canonical entity with proper mediasource_{id},
    // chapters stripped of Emby ImagePath, and people containing PublicId + PrimaryImageTag!
    let v1080 = emby_db::repo::items::get_by_path_projected(
        &pool,
        None,
        &m1080_s,
        emby_db::repo::items::MediaItemFields::default(),
    )
    .await?
    .ok_or_else(|| anyhow::anyhow!("1080p movie must be imported directly"))?;
    let v4k = emby_db::repo::items::get_by_path_projected(
        &pool,
        None,
        &m4k_s,
        emby_db::repo::items::MediaItemFields::default(),
    )
    .await?
    .ok_or_else(|| anyhow::anyhow!("4K movie must be imported directly"))?;
    assert_eq!(
        v1080.entity_id, v4k.entity_id,
        "multi-version movies sharing Tmdb ID must merge onto one canonical entity"
    );
    assert_eq!(
        v1080.media_sources[0]["Id"],
        format!("mediasource_{}", v1080.id)
    );
    assert_eq!(
        v4k.media_sources[0]["Id"],
        format!("mediasource_{}", v4k.id)
    );
    assert!(
        v1080.chapters[0].get("ImagePath").is_none(),
        "source Emby private ImagePath must be stripped from chapters"
    );
    assert_ne!(v1080.id, v4k.id);
    assert_eq!(v1080.audio_codec.as_deref(), Some("aac"));
    assert_eq!(v4k.audio_codec.as_deref(), Some("eac3"));
    assert_selected_imported_file(&app, &admin_token, v1080.id, v4k.id, b"4k").await;
    assert_selected_imported_file(&app, &admin_token, v1080.id, v1080.id, b"1080p").await;
    let first_person = &v1080.people[0];
    assert!(
        first_person["PublicId"]
            .as_str()
            .is_some_and(|s| !s.is_empty()),
        "people must carry PublicId without cache_item_person_projection: {first_person}"
    );
    assert!(
        first_person["PrimaryImageTag"]
            .as_str()
            .is_some_and(|s| !s.is_empty()),
        "people must carry PrimaryImageTag from PersonImportCache: {first_person}"
    );

    let actor = emby_db::repo::people::get_by_identity(&pool, &actor_key)
        .await?
        .ok_or_else(|| anyhow::anyhow!("missing imported actor"))?;
    assert_eq!(actor.id, actors[0].id);
    assert!(actor.image_path.is_some());
    assert_eq!(
        first_person["PrimaryImageTag"].as_str(),
        actor.primary_image_tag.as_deref()
    );

    // STRM target parsed directly from .strm file!
    let vstrm = emby_db::repo::items::get_by_path_projected(
        &pool,
        None,
        &mstrm_s,
        emby_db::repo::items::MediaItemFields::default(),
    )
    .await?
    .ok_or_else(|| anyhow::anyhow!("strm movie must be imported directly"))?;
    assert_eq!(
        vstrm.strm_target.as_deref(),
        Some("https://cdn.example.test/strm-film.mkv")
    );

    // Ghost files & ghost series must NOT exist in DB!
    assert!(
        emby_db::repo::items::get_by_path_projected(
            &pool,
            None,
            &ghost_movie_s,
            emby_db::repo::items::MediaItemFields::default(),
        )
        .await?
        .is_none()
    );
    assert!(
        emby_db::repo::items::get_by_path_projected(
            &pool,
            None,
            &ghost_ep_s,
            emby_db::repo::items::MediaItemFields::default(),
        )
        .await?
        .is_none()
    );
    let ghost_series_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM media_entities WHERE name = 'Ghost Show' AND library_id = $1",
    )
    .bind(
        emby_db::repo::items::get_by_path_projected(
            &pool,
            None,
            &ep1_s,
            emby_db::repo::items::MediaItemFields::default(),
        )
        .await?
        .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?
        .library_id,
    )
    .fetch_one(&pool)
    .await?;
    assert_eq!(
        ghost_series_count, 0,
        "ghost Series with no disk files must not be created"
    );

    // Hierarchy, stable content identity, chapters and live item counts.
    let ep1_row = emby_db::repo::items::get_by_path_projected(
        &pool,
        None,
        &ep1_s,
        emby_db::repo::items::MediaItemFields::default(),
    )
    .await?
    .ok_or_else(|| anyhow::anyhow!("Episode 1 must be imported directly"))?;
    assert!(ep1_row.series_id.is_some() && ep1_row.season_id.is_some());
    assert_eq!(ep1_row.intro_start_ticks, Some(1_000_000_000));
    let ep1_udk: i64 = sqlx::query_scalar("SELECT content_id FROM media_entities WHERE id = $1")
        .bind(ep1_row.entity_id)
        .fetch_one(&pool)
        .await?;
    assert_eq!(
        ep1_udk,
        content_for_alias(&pool, &format!("episode:tmdb:{series_tmdb}:s1:e1")).await
    );

    let movie_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM media_entities WHERE library_id=$1 AND type='Movie' AND primary_version_id IS NOT NULL",
    )
    .bind(v1080.library_id)
    .fetch_one(&pool)
    .await?;
    assert_eq!(
        movie_count, 2,
        "2 unique movie entities (Direct Film + Strm Film)"
    );

    // Pre-existing IMDb watch history must have upgraded to TMDB canonical key on fresh insert.
    let upgraded_ud: (bool, i32, bool) = sqlx::query_as(
        "SELECT played, play_count, is_favorite FROM user_item_data WHERE user_id = $1 AND content_id = $2",
    )
    .bind(admin_id)
    .bind(content_for_alias(&pool, &format!("movie:tmdb:{movie_tmdb}")).await)
    .fetch_one(&pool)
    .await?;
    assert_eq!(upgraded_ud, (true, 4, true));

    // Non-admin Cancel must be rejected with 403; Cancel on finished job returns 404.
    let forbidden_cancel = app
        .post(&format!("/Linlang/Import/Emby/{job_id}/Cancel"))
        .header("X-Emby-Authorization", emby_auth_header(&regular_token))
        .send()
        .await?;
    assert_eq!(forbidden_cancel.status(), StatusCode::FORBIDDEN);
    let finished_cancel = app
        .post(&format!("/Linlang/Import/Emby/{job_id}/Cancel"))
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .send()
        .await?;
    assert_eq!(finished_cancel.status(), StatusCode::NOT_FOUND);

    // 2. Idempotent re-run succeeds with 0 failures and no duplicate versions!
    let rerun_resp = app
        .post("/Linlang/Import/Emby")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ServerUrl": mock_url,
            "ApiKey": "mock-key",
            "ExpectedServerId": srv_id,
            "LibraryIds": ["lib-movies", "lib-tv"]
        }))
        .send()
        .await?;
    assert_eq!(rerun_resp.status(), StatusCode::ACCEPTED);
    let rerun_id = rerun_resp.json::<Value>().await?["Id"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("expected a string"))?
        .to_owned();
    let rerun_job = wait_for_job_done(&app, &admin_token, &rerun_id).await;
    assert_eq!(rerun_job["State"], "Completed", "rerun failed: {rerun_job}");
    assert_eq!(rerun_job["Failed"], 0);
    assert_selected_imported_file(&app, &admin_token, v1080.id, v4k.id, b"4k").await;

    // 3. Cancel / Stop running migration job via POST /Linlang/Import/Emby/{id}/Cancel!
    stall_items.store(true, Ordering::SeqCst);
    let cancel_start = app
        .post("/Linlang/Import/Emby")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ServerUrl": mock_url,
            "ApiKey": "mock-key",
            "ExpectedServerId": srv_id,
            "LibraryIds": ["lib-movies", "lib-tv"]
        }))
        .send()
        .await?;
    assert_eq!(cancel_start.status(), StatusCode::ACCEPTED);
    let cancel_job_id = cancel_start.json::<Value>().await?["Id"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("expected a string"))?
        .to_owned();

    // Wait until the worker is actively blocked fetching /Items.
    tokio::time::timeout(Duration::from_secs(5), entered_stall.notified())
        .await
        .map_err(|err| anyhow::anyhow!("worker must enter stalled /Items request: {err:?}"))?;

    let active_delete = app
        .delete(&format!("/Linlang/Import/Emby/{cancel_job_id}"))
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .send()
        .await?;
    assert_eq!(active_delete.status(), StatusCode::NOT_FOUND);

    let cancel_resp = app
        .post(&format!("/Linlang/Import/Emby/{cancel_job_id}/Cancel"))
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .send()
        .await?;
    assert_eq!(cancel_resp.status(), StatusCode::ACCEPTED);

    let cancelled_job = wait_for_job_done(&app, &admin_token, &cancel_job_id).await;
    assert_eq!(
        cancelled_job["State"], "Cancelled",
        "job must finish in Cancelled state: {cancelled_job}"
    );
    assert_eq!(cancelled_job["Phase"], "cancelled");
    assert!(cancelled_job["Error"].is_null());
    assert!(
        cancelled_job["Libraries"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("expected an array"))?
            .iter()
            .any(|l| l["State"] == "Cancelled")
    );

    // Cancelled job can be deleted cleanly AND releases the migration semaphore!
    let cancelled_id = Uuid::parse_str(&cancel_job_id)?;
    assert!(
        !emby_db::repo::import_jobs::mark_library_completed(&pool, cancelled_id, "lib-movies")
            .await?
    );
    assert!(
        !emby_db::repo::import_jobs::mark_library_running(&pool, cancelled_id, "lib-tv").await?
    );
    let del_resp = app
        .delete(&format!("/Linlang/Import/Emby/{cancel_job_id}"))
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .send()
        .await?;
    assert_eq!(del_resp.status(), StatusCode::NO_CONTENT);

    stall_items.store(false, Ordering::SeqCst);
    release_stall.notify_waiters();
    let after_cancel = app
        .post("/Linlang/Import/Emby")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ServerUrl": mock_url,
            "ApiKey": "mock-key",
            "ExpectedServerId": srv_id,
            "LibraryIds": ["lib-movies"]
        }))
        .send()
        .await?;
    assert_eq!(
        after_cancel.status(),
        StatusCode::ACCEPTED,
        "semaphore must be released after cancellation"
    );
    let after_id = after_cancel.json::<Value>().await?["Id"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("expected a string"))?
        .to_owned();
    let after_job = wait_for_job_done(&app, &admin_token, &after_id).await;
    assert_eq!(after_job["State"], "Completed");

    // 4. Cancel during stalled artwork download MUST abort immediately (never hang in join()).
    stall_images.store(true, Ordering::SeqCst);
    let art_cancel_start = app
        .post("/Linlang/Import/Emby")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ServerUrl": mock_url,
            "ApiKey": "mock-key",
            "ExpectedServerId": srv_id,
            "LibraryIds": ["lib-movies"]
        }))
        .send()
        .await?;
    assert_eq!(art_cancel_start.status(), StatusCode::ACCEPTED);
    let art_cancel_id = art_cancel_start.json::<Value>().await?["Id"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("expected a string"))?
        .to_owned();
    tokio::time::timeout(Duration::from_secs(5), entered_image_stall.notified())
        .await
        .map_err(|err| {
            anyhow::anyhow!("artwork pipeline must enter stalled image download: {err:?}")
        })?;
    let art_cancel_resp = app
        .post(&format!("/Linlang/Import/Emby/{art_cancel_id}/Cancel"))
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .send()
        .await?;
    assert_eq!(art_cancel_resp.status(), StatusCode::ACCEPTED);
    // Must complete promptly BEFORE `release_image_stall` is ever notified!
    assert!(
        app.state
            .jobs
            .wait_for_active_jobs(Duration::from_secs(3))
            .await,
        "cancelling during artwork drain must abort immediately without waiting on join()"
    );
    let art_cancelled = wait_for_job_done(&app, &admin_token, &art_cancel_id).await;
    assert_eq!(art_cancelled["State"], "Cancelled");
    stall_images.store(false, Ordering::SeqCst);
    release_image_stall.notify_waiters();

    assert_cancel_finishes_started_image_write(&app, &admin_token, &mock_url, v1080.entity_id)
        .await;
    let _ = std::fs::remove_dir_all(&root);
    Ok(())
}

async fn assert_selected_imported_file(
    app: &TestApp,
    token: &str,
    requested: i64,
    selected: i64,
    expected: &[u8],
) {
    let id = format!("mediasource_{selected}");
    let info: Value = app
        .post_auth(&format!("/Items/{requested}/PlaybackInfo"), token)
        .json(&json!({"MediaSourceId":id,"IsPlayback":true}))
        .send()
        .await
        .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
        .error_for_status()
        .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
        .json()
        .await
        .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
    let sources = info["MediaSources"]
        .as_array()
        .unwrap_or_else(|| panic!("expected an array"));
    assert_eq!(sources.len(), 1);
    assert_eq!(sources[0]["Id"], id);
    assert_eq!(sources[0]["ItemId"], selected.to_string());
    let direct = sources[0]["DirectStreamUrl"]
        .as_str()
        .unwrap_or_else(|| panic!("expected a string"));
    for path in [
        direct,
        &format!("/Videos/{requested}/original.mkv?MediaSourceId={id}"),
    ] {
        let data = app
            .get_auth(path, token)
            .send()
            .await
            .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
            .error_for_status()
            .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
            .bytes()
            .await
            .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
        assert_eq!(data.as_ref(), expected);
    }
}

async fn assert_cancel_finishes_started_image_write(
    app: &TestApp,
    token: &str,
    source: &str,
    entity_id: i64,
) {
    let pool = &app.state.db;
    // Force a real replacement. Lock only the image slot so a normal import
    // can proceed through the download and into the write transaction.
    let original: String = sqlx::query_scalar(
        "SELECT tag FROM images WHERE entity_id=$1 AND image_type='Primary' AND image_index=0",
    )
    .bind(entity_id)
    .fetch_one(pool)
    .await
    .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
    sqlx::query("UPDATE images SET tag='stale' WHERE entity_id=$1 AND image_type='Primary' AND image_index=0")
        .bind(entity_id)
        .execute(pool)
        .await
        .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
    let mut barrier = pool
        .begin()
        .await
        .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
    let blocker = sqlx::query_scalar(
        "SELECT pg_backend_pid() FROM images WHERE entity_id=$1 AND image_type='Primary' AND image_index=0 FOR UPDATE",
    )
    .bind(entity_id)
    .fetch_one(&mut *barrier)
    .await
    .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));

    let ack = app
        .post_auth("/Linlang/Import/Emby", token)
        .json(&json!({"ServerUrl":source, "ApiKey":"mock-key", "LibraryIds":["lib-movies"]}))
        .send()
        .await
        .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
        .error_for_status()
        .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
        .json::<Value>()
        .await
        .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
    let job_id = ack["Id"]
        .as_str()
        .unwrap_or_else(|| panic!("expected a string"));
    let (_, query) = crate::common::wait_for_blocked_query(&mut barrier, blocker)
        .await
        .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
    assert!(
        query.contains("images") && query.contains("INSERT"),
        "{query}"
    );
    let cancelled = app
        .post_auth(&format!("/Linlang/Import/Emby/{job_id}/Cancel"), token)
        .send()
        .await
        .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
    assert_eq!(cancelled.status(), StatusCode::ACCEPTED);
    barrier
        .commit()
        .await
        .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
    let job = wait_for_job_done(app, token, job_id).await;
    assert_eq!(job["State"], "Cancelled", "{job}");
    let final_tag: String = sqlx::query_scalar(
        "SELECT tag FROM images WHERE entity_id=$1 AND image_type='Primary' AND image_index=0",
    )
    .bind(entity_id)
    .fetch_one(pool)
    .await
    .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
    assert_eq!(
        final_tag, original,
        "accepted write must finish before cancellation settles"
    );
}

mod lazy_tv {
    use super::*;
    use crate::common::empty_media_insert;
    use base64::{Engine, engine::general_purpose::STANDARD};
    use emby_db::{
        PgPool,
        models::MediaItemRow,
        repo::{items, libraries},
    };
    use tokio::sync::{Mutex, Notify};

    const POSTER: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC";

    async fn poster() -> impl IntoResponse {
        (
            [("content-type", "image/png")],
            STANDARD
                .decode(POSTER)
                .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}")),
        )
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Scenario {
        Fresh,
        Existing,
        LockedCollision,
        SeasonCollision,
        TwoSeasons { numbered: bool },
        MixedUnnumbered { explicit_first: bool },
        Reimport,
        ParentFieldLocks,
        CancelAfterFailure,
        CancelPrefetch,
        FailPrefetch,
    }

    struct TvSource {
        server_id: String,
        tmdb: String,
        tvdb: String,
        scenario: Scenario,
        reimport_episodes: Mutex<Vec<Value>>,
        requests: Mutex<Vec<String>>,
        paused: Notify,
        resume: Notify,
    }

    impl TvSource {
        fn hierarchy(&self) -> Vec<Value> {
            let mut series = json!({
                "Id": "series-a", "Name": "Series A", "Type": "Series", "Path": "/tv/A",
                "Overview": "Imported overview", "ProviderIds": {"Tmdb": self.tmdb},
                "People": [{"Id": "actor-a", "Name": "Actor A", "Type": "Actor"}]
            });
            if self.scenario == Scenario::LockedCollision {
                series["ProviderIds"]["Tvdb"] = json!(self.tvdb);
            }
            if matches!(self.scenario, Scenario::Fresh | Scenario::LockedCollision) {
                series["ImageTags"] = json!({"Logo": "corrupt"});
            }
            if matches!(
                self.scenario,
                Scenario::MixedUnnumbered { .. }
                    | Scenario::Reimport
                    | Scenario::ParentFieldLocks
                    | Scenario::CancelAfterFailure
            ) {
                let mut season = json!({
                    "Id": "season-u", "Type": "Season", "SeriesId": "series-a",
                    "Name": "Volume U", "Overview": "Explicit overview"
                });
                if self.scenario == Scenario::ParentFieldLocks {
                    season["People"] = series["People"].clone();
                    for parent in [&mut series, &mut season] {
                        parent["LockedFields"] = json!(["Cast", "Images"]);
                        parent["ImageTags"] = json!({"Primary": "imported"});
                    }
                }
                return vec![series, season];
            }
            if self.scenario == Scenario::SeasonCollision {
                let shared = json!({"Tmdb": format!("{}:1", self.tmdb)});
                return vec![
                    series,
                    json!({
                        "Id": "season-a", "Type": "Season", "SeriesId": "series-a",
                        "Name": "Volume A", "IndexNumber": 1, "ProviderIds": shared
                    }),
                    json!({
                        "Id": "series-b", "Type": "Series", "Name": "Series B",
                        "ProviderIds": {"Tmdb": self.tvdb}
                    }),
                    json!({
                        "Id": "season-b", "Type": "Season", "SeriesId": "series-b",
                        "Name": "Volume B", "IndexNumber": 1, "ProviderIds": shared
                    }),
                ];
            }
            if let Scenario::TwoSeasons { numbered } = self.scenario {
                let mut items = vec![series];
                for n in 1..=2 {
                    let mut season = json!({
                        "Id": format!("season-{n}"), "Type": "Season", "SeriesId": "series-a",
                        "Name": format!("Volume {n}"), "Overview": format!("Overview {n}")
                    });
                    if numbered {
                        season["IndexNumber"] = json!(n);
                    }
                    items.push(season);
                }
                return items;
            }
            vec![
                series,
                json!({
                    "Id": "season-a", "Name": "First season", "Type": "Season",
                    "SeriesId": "series-a", "IndexNumber": 1,
                    "ProviderIds": {"Tmdb": format!("{}:1", self.tmdb)}
                }),
                json!({
                    "Id": "series-b", "Name": "Series B", "Type": "Series",
                    "People": [{"Id": "actor-b", "Name": "Actor B", "Type": "Actor"}]
                }),
                json!({
                    "Id": "season-b", "Name": "Empty season", "Type": "Season",
                    "SeriesId": "series-b", "IndexNumber": 1
                }),
            ]
        }

        async fn episodes(&self) -> Vec<Value> {
            if matches!(
                self.scenario,
                Scenario::Reimport | Scenario::ParentFieldLocks
            ) {
                return self.reimport_episodes.lock().await.clone();
            }
            if self.scenario == Scenario::CancelAfterFailure {
                return vec![malformed_episode(), episode(2, "season-u", Some(7))];
            }
            if self.scenario == Scenario::SeasonCollision {
                let mut second = episode(2, "season-b", Some(1));
                second["SeriesId"] = json!("series-b");
                second["Path"] = json!("/tv/B/Season 01/E2.mkv");
                return vec![episode(1, "season-a", Some(1)), second];
            }
            if let Scenario::MixedUnnumbered { explicit_first } = self.scenario {
                let order = if explicit_first { [2, 1] } else { [1, 2] };
                return order
                    .into_iter()
                    .map(|n| episode(n, if n == 1 { "series-a" } else { "season-u" }, None))
                    .collect();
            }
            if matches!(self.scenario, Scenario::TwoSeasons { .. }) {
                // Share the folder so only ParentId identifies the season.
                return (1..=2)
                    .map(|n| {
                        json!({
                            "Id": format!("ep-{n}"), "Type": "Episode", "SeriesId": "series-a",
                            "ParentId": format!("season-{n}"), "IndexNumber": 1,
                            "Path": format!("/tv/A/Season 01/E{n}.mkv")
                        })
                    })
                    .collect();
            }
            (1..=3)
                .map(|n| {
                    json!({
                        "Id": format!("ep-{n}"), "Name": format!("Episode {n}"),
                        "Type": "Episode", "SeriesId": "series-a", "SeriesName": "A",
                        "ParentId": if n == 1 { "series-a" } else { "season-a" },
                        "ParentIndexNumber": 1, "IndexNumber": n,
                        "Path": format!("/tv/A/Season 01/E{n}.mkv")
                    })
                })
                .collect()
        }

        async fn page(
            State(source): State<Arc<Self>>,
            Query(query): Query<HashMap<String, String>>,
        ) -> axum::response::Response {
            if let Some(ids) = query.get("Ids") {
                source.requests.lock().await.push(format!("Ids={ids}"));
                if source.scenario == Scenario::Reimport {
                    if ids.split(',').any(|id| id == "unavailable") {
                        return StatusCode::BAD_GATEWAY.into_response();
                    }
                    let people: Vec<_> = ids
                        .split(',')
                        .filter(|id| *id != "missing")
                        .map(|id| {
                            let name = if id == "actor-a" { "Actor A" } else { id };
                            json!({"Id":id, "Name":name})
                        })
                        .collect();
                    return Json(json!({"Items":people})).into_response();
                }
                if matches!(
                    source.scenario,
                    Scenario::Fresh | Scenario::CancelAfterFailure
                ) {
                    // Observe committed episode rows before finalization updates the parent.
                    source.paused.notify_one();
                    source.resume.notified().await;
                }
                return Json(json!({"Items": [{"Id": "actor-a", "Name": "Actor A"}]}))
                    .into_response();
            }
            let types = query.get("IncludeItemTypes").cloned().unwrap_or_default();
            source.requests.lock().await.push(types.clone());
            match types.as_str() {
                "Series,Season" => {
                    let mut items = source.hierarchy();
                    let total = items.len();
                    if matches!(
                        source.scenario,
                        Scenario::CancelPrefetch | Scenario::FailPrefetch
                    ) {
                        if query["StartIndex"] == "0" {
                            items.truncate(2);
                        } else if source.scenario == Scenario::FailPrefetch {
                            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
                        } else {
                            source.paused.notify_one();
                            source.resume.notified().await;
                            items = items.split_off(2);
                        }
                    }
                    Json(json!({"Items": items, "TotalRecordCount": total})).into_response()
                }
                "Movie,Episode,Video" => {
                    let items = source.episodes().await;
                    Json(json!({"Items": items, "TotalRecordCount": items.len()})).into_response()
                }
                _ => StatusCode::BAD_REQUEST.into_response(),
            }
        }
    }

    struct Fixture {
        app: TestApp,
        pool: PgPool,
        token: String,
        root: tempfile::TempDir,
        source: Arc<TvSource>,
        posters_broken: bool,
    }

    impl Fixture {
        async fn new(scenario: Scenario) -> Self {
            let app = TestApp::spawn().await;
            let pool = test_pool().await;
            let server_id = format!("lazy-tv-{}", Uuid::new_v4().simple());
            let (_, token) = create_and_login_admin(&app, &pool, &server_id).await;
            let root = tempfile::tempdir()
                .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
            let season = root.path().join("A/Season 01");
            tokio::fs::create_dir_all(&season)
                .await
                .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
            for n in 1..=3 {
                tokio::fs::write(season.join(format!("E{n}.mkv")), b"episode")
                    .await
                    .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
            }
            let source = Arc::new(TvSource {
                server_id,
                tmdb: unique_tmdb().to_string(),
                tvdb: unique_tmdb().to_string(),
                scenario,
                reimport_episodes: Mutex::default(),
                requests: Mutex::default(),
                paused: Notify::new(),
                resume: Notify::new(),
            });
            Self {
                app,
                pool,
                token,
                root,
                source,
                posters_broken: false,
            }
        }

        async fn start(&self) -> String {
            let router = Router::new()
                .route(
                    "/System/Info",
                    get(|State(s): State<Arc<TvSource>>| async move {
                        Json(json!({"Id": s.server_id, "ServerName": "TV source"}))
                    }),
                )
                .route(
                    "/Library/VirtualFolders",
                    get(|| async {
                        Json(json!([{
                            "Id": "tv", "Name": "TV library", "CollectionType": "tvshows",
                            "Locations": ["/tv"]
                        }]))
                    }),
                )
                .route("/Users/Query", get(|| async { Json(json!({"Items": []})) }))
                .route("/Items", get(TvSource::page))
                .route("/Items/series-a/Images/Primary", get(poster))
                .route("/Items/season-u/Images/Primary", get(poster))
                .route("/Items/ep-1/Images/Logo", get(poster))
                .route(
                    "/Items/ep-1/Images/Primary",
                    if self.posters_broken {
                        get(|| async { ([("content-type", "image/jpeg")], JPEG_HEADER) })
                    } else {
                        get(poster)
                    },
                )
                .route(
                    "/Items/ep-2/Images/Primary",
                    if self.posters_broken {
                        get(|| async { StatusCode::NOT_FOUND })
                    } else {
                        get(poster)
                    },
                )
                .route(
                    "/Items/series-a/Images/Logo",
                    get(|State(s): State<Arc<TvSource>>| async move {
                        s.requests.lock().await.push("Logo".into());
                        ([(axum::http::header::CONTENT_TYPE, "image/png")], "bad png")
                    }),
                )
                .with_state(Arc::clone(&self.source));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
            let url = format!(
                "http://{}",
                listener
                    .local_addr()
                    .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
            );
            tokio::spawn(async move {
                axum::serve(listener, router)
                    .await
                    .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
            });
            let response = self
                .app
                .post_auth("/Linlang/Import/Emby", &self.token)
                .json(&json!({
                    "ServerUrl": url, "ApiKey": "mock-key", "LibraryIds": ["tv"],
                    "PathMappings": [{"From": "/tv", "To": self.root.path()}]
                }))
                .send()
                .await
                .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
            assert_eq!(response.status(), StatusCode::ACCEPTED);
            response
                .json::<Value>()
                .await
                .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))["Id"]
                .as_str()
                .unwrap_or_else(|| panic!("expected a string"))
                .to_owned()
        }

        async fn wait_paused(&self) {
            tokio::time::timeout(Duration::from_secs(5), self.source.paused.notified())
                .await
                .unwrap_or_else(|err| {
                    panic!("the expected source request did not arrive: {err:?}")
                });
        }

        async fn run_episodes(&self, episodes: Vec<Value>) -> Value {
            *self.source.reimport_episodes.lock().await = episodes;
            let id = self.start().await;
            let job = wait_for_job_done(&self.app, &self.token, &id).await;
            assert_eq!(job["State"], "Completed", "{job}");
            job
        }

        async fn import_episodes(&self, episodes: Vec<Value>, expected_imported: usize) {
            let job = self.run_episodes(episodes).await;
            assert_eq!(job["Failed"], 0, "{job}");
            assert_eq!(job["Imported"], expected_imported, "{job}");
        }

        async fn seed_library(&self) -> i64 {
            libraries::insert(
                &self.pool,
                &self.source.server_id,
                "tvshows",
                &json!([self.root.path()]),
                &json!({
                    "LinlangAllowMassDelete": true,
                    "LinlangMountSentinelFile": ".mounted",
                    "LinlangRefreshMetadataDuringLibraryScan": false,
                    "PathInfos": [{"Path":self.root.path(),"Username":"reader"}]
                }),
            )
            .await
            .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
        }

        async fn library_id(&self) -> i64 {
            sqlx::query_scalar(
                "SELECT id FROM libraries WHERE options->'LinlangEmbyImport'->>'ServerId' = $1",
            )
            .bind(&self.source.server_id)
            .fetch_one(&self.pool)
            .await
            .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
        }

        async fn hierarchy_counts(&self) -> (i64, i64) {
            sqlx::query_as(
                r#"SELECT
                    (SELECT count(*) FROM media_entities
                     WHERE library_id = $1 AND type IN ('Series', 'Season')),
                    (SELECT count(*) FROM media_versions
                     WHERE library_id = $1 AND is_synthetic)"#,
            )
            .bind(self.library_id().await)
            .fetch_one(&self.pool)
            .await
            .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
        }

        async fn series(&self) -> MediaItemRow {
            items::find_canonical_entity_row_by_provider(
                &self.pool,
                self.library_id().await,
                "Series",
                "Tmdb",
                &self.source.tmdb,
            )
            .await
            .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
            .unwrap_or_else(|| panic!("missing fixture record"))
        }

        async fn episode_at(&self, library_id: i64, n: i32) -> MediaItemRow {
            let path = self.root.path().join(format!("A/Season 01/E{n}.mkv"));
            items::get_by_path_projected(
                &self.pool,
                Some(library_id),
                &path.to_string_lossy(),
                items::MediaItemFields::default(),
            )
            .await
            .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
            .unwrap_or_else(|| panic!("missing fixture record"))
        }

        async fn key_and_xmin(&self, entity_id: i64) -> (i64, i64) {
            sqlx::query_as(
                "SELECT content_id, xmin::text::bigint FROM media_entities WHERE id = $1",
            )
            .bind(entity_id)
            .fetch_one(&self.pool)
            .await
            .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
        }

        async fn episodes(&self, series_id: i64) -> Vec<(i64, i64, i64)> {
            let rows: Vec<(i64, i64, i64)> = sqlx::query_as(
                r#"SELECT e.id, e.content_id, e.xmin::text::bigint FROM media_entities e
                   JOIN catalog_entries c ON c.id=e.id
                   WHERE c.series_id=$1 AND e.type='Episode' ORDER BY e.index_number"#,
            )
            .bind(series_id)
            .fetch_all(&self.pool)
            .await
            .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
            assert_eq!(rows.len(), 3);
            for (offset, (_, key, _)) in rows.iter().enumerate() {
                assert_eq!(
                    key,
                    &content_for_alias(
                        &self.pool,
                        &format!("episode:tmdb:{}:s1:e{}", self.source.tmdb, offset + 1)
                    )
                    .await
                );
            }
            rows
        }
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL test database"]
    async fn fresh_import_finalizes_series_without_rewriting_episode_keys() -> anyhow::Result<()> {
        let f = Fixture::new(Scenario::Fresh).await;
        let id = f.start().await;
        f.wait_paused().await;
        let series = f.series().await;
        assert_eq!(series.overview.as_deref(), Some("Imported overview"));
        assert_eq!(series.people, json!([]));
        let season =
            items::find_synthetic_season_by_number(&f.pool, series.library_id, series.id, Some(1))
                .await?
                .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;
        assert_eq!(season.name, "First season");
        assert_eq!(season.provider_ids["Tmdb"], format!("{}:1", f.source.tmdb));
        let before = f.episodes(series.id).await;
        f.source.resume.notify_one();

        let job = wait_for_job_done(&f.app, &f.token, &id).await;
        assert_eq!(job["State"], "Completed", "{job}");
        assert_eq!(job["Total"], 7);
        assert_eq!(job["Processed"], 7);
        assert_eq!(job["Imported"], 5);
        assert_eq!(job["Skipped"], 2, "empty series and season");
        assert_eq!(f.hierarchy_counts().await, (2, 2));
        let empty_folders: i64 = sqlx::query_scalar(
            r#"SELECT count(*) FROM media_entities
               WHERE library_id = $1 AND name IN ('Series B', 'Empty season')"#,
        )
        .bind(series.library_id)
        .fetch_one(&f.pool)
        .await?;
        assert_eq!(empty_folders, 0);
        assert_eq!(
            *f.source.requests.lock().await,
            [
                "Series,Season",
                "Movie,Episode,Video",
                "Ids=actor-a",
                "Logo"
            ]
        );

        let finalized = f.series().await;
        assert_eq!(finalized.people[0]["Name"], "Actor A");
        let series_xmin: i64 =
            sqlx::query_scalar("SELECT xmin::text::bigint FROM media_entities WHERE id = $1")
                .bind(finalized.entity_id)
                .fetch_one(&f.pool)
                .await?;
        let after = f.episodes(finalized.id).await;
        assert_eq!(
            before, after,
            "episode IDs, keys and xmin must stay unchanged"
        );
        for (_, _, episode_xmin) in after {
            assert!(episode_xmin < series_xmin);
        }

        assert_eq!(job["Failed"], 1, "{job}");
        let failures = job["SummaryJson"]["Failures"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("expected an array"))?;
        assert_eq!(failures.len(), 1);
        let failure = &failures[0];
        assert_eq!(failure["Stage"], "artwork");
        assert_eq!(failure["LibraryName"], "TV library");
        assert_eq!(failure["ItemName"], "Series A");
        assert_eq!(failure["ItemType"], "Series");
        assert_eq!(failure["Path"], json!(f.root.path().join("A")));
        assert!(failure["Error"].as_str().is_some_and(|e| !e.is_empty()));
        Ok(())
    }

    async fn import_over_existing_series(same_provider: bool) {
        let f = Fixture::new(Scenario::Existing).await;
        let library = f.seed_library().await;
        let mut seed = empty_media_insert("Original".into(), "Series", library);
        seed.is_folder = true;
        seed.is_synthetic = true;
        let survivor = if same_provider {
            seed.provider_ids = json!({"Tmdb": f.source.tmdb});
            items::insert_migrated_item(&f.pool, &seed)
                .await
                .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
                .0
        } else {
            seed.path = Some(f.root.path().join("A").to_string_lossy().into_owned());
            items::insert(&f.pool, &seed)
                .await
                .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
        };

        let id = f.start().await;
        let job = wait_for_job_done(&f.app, &f.token, &id).await;
        assert_eq!(job["State"], "Completed", "{job}");
        assert_eq!(job["Failed"], 0, "{job}");
        let series = f.series().await;
        let options: Value = sqlx::query_scalar("SELECT options FROM libraries WHERE id = $1")
            .bind(library)
            .fetch_one(&f.pool)
            .await
            .unwrap_or_else(|err| panic!("read imported library: {err}"));
        assert_eq!(options["LinlangEmbyImport"]["ServerId"], f.source.server_id);
        assert_eq!(options["LinlangAllowMassDelete"], true);
        assert_eq!(options["LinlangMountSentinelFile"], ".mounted");
        assert_eq!(options["LinlangRefreshMetadataDuringLibraryScan"], false);
        assert_eq!(options["PathInfos"][0]["Username"], "reader");
        assert_eq!(series.id, survivor);
        assert_eq!(series.provider_ids["Tmdb"], f.source.tmdb);
        assert_eq!(series.name, "Series A");
        assert_eq!(series.overview.as_deref(), Some("Imported overview"));
        assert_eq!(series.people[0]["Name"], "Actor A");
        assert_eq!(f.hierarchy_counts().await, (2, 2));
        f.episodes(survivor).await;
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL test database"]
    async fn reimport_upgrades_a_scanner_placeholder_in_place() {
        import_over_existing_series(false).await;
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL test database"]
    async fn provider_collision_links_children_to_the_surviving_series_version() {
        import_over_existing_series(true).await;
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL test database"]
    async fn locked_tvdb_collision_preserves_metadata_artwork_and_episode_keys()
    -> anyhow::Result<()> {
        let f = Fixture::new(Scenario::LockedCollision).await;
        let library = f.seed_library().await;
        let mut seed = empty_media_insert("Curated Locked Show".into(), "Series", library);
        seed.is_folder = true;
        seed.is_synthetic = true;
        seed.is_locked = true;
        seed.overview = Some("Curated overview".into());
        seed.people = json!([{"Id": "curated", "Name": "Curated Actor", "Type": "Actor"}]);
        seed.provider_ids = json!({"Tvdb": f.source.tvdb});
        let (series_id, entity_id) = items::insert_migrated_item(&f.pool, &seed).await?;
        crate::common::set_artwork(&f.pool, series_id, &[("Logo", "curated-logo")]).await;

        let mut child = empty_media_insert("Existing episode".into(), "Episode", library);
        child.series_id = Some(series_id);
        child.parent_index_number = Some(1);
        child.index_number = Some(9);
        let path = f.root.path().join("A/Existing.mkv");
        child.path = Some(path.to_string_lossy().into_owned());
        let (_, child_entity) = items::insert_migrated_item(&f.pool, &child).await?;
        let series_before = f.key_and_xmin(entity_id).await;
        let cast_before = items::get_by_id(&f.pool, series_id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?
            .people;
        assert_eq!(cast_before[0]["Id"], "curated");
        let child_before = f.key_and_xmin(child_entity).await;
        assert_eq!(
            series_before.0,
            content_for_alias(&f.pool, &format!("series:tvdb:{}", f.source.tvdb)).await
        );
        assert_eq!(
            child_before.0,
            content_for_alias(&f.pool, &format!("episode:tvdb:{}:s1:e9", f.source.tvdb)).await
        );

        for _ in 0..2 {
            f.source.requests.lock().await.clear();
            let id = f.start().await;
            let job = wait_for_job_done(&f.app, &f.token, &id).await;
            assert_eq!(job["State"], "Completed", "{job}");
            assert_eq!(job["Failed"], 0, "{job}");
            assert_eq!(job["Total"], 7);
            assert_eq!(job["Processed"], 7);
            assert_eq!(job["Imported"], 5);
            assert_eq!(job["Skipped"], 2);
            assert_eq!(
                *f.source.requests.lock().await,
                ["Series,Season", "Movie,Episode,Video"],
                "the preserved series must not fetch cast or artwork"
            );
            assert_eq!(f.hierarchy_counts().await, (2, 2));
            let series = items::get_by_id(&f.pool, series_id)
                .await?
                .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;
            assert_eq!(series.entity_id, entity_id);
            assert!(series.is_locked);
            assert_eq!(series.name, seed.name);
            assert_eq!(series.overview, seed.overview);
            assert_eq!(series.people, cast_before);
            assert_eq!(series.image_tags, json!({"Logo":"curated-logo"}));
            assert_eq!(series.provider_ids, seed.provider_ids);
            assert_eq!(f.key_and_xmin(entity_id).await, series_before);
            assert_eq!(f.key_and_xmin(child_entity).await, child_before);
            for n in 1..=3 {
                let episode = f.episode_at(library, n).await;
                assert_eq!(episode.series_id, Some(series_id));
                assert_eq!(
                    f.key_and_xmin(episode.entity_id).await.0,
                    content_for_alias(&f.pool, &format!("episode:tvdb:{}:s1:e{n}", f.source.tvdb))
                        .await
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL test database"]
    async fn locked_season_on_an_existing_path_preserves_curated_fields() -> anyhow::Result<()> {
        let f = Fixture::new(Scenario::ParentFieldLocks).await;
        let episodes = vec![episode(1, "season-u", Some(7))];
        f.import_episodes(episodes.clone(), 3).await;
        let child = f.episode_at(f.library_id().await, 1).await;
        let id = child
            .season_id
            .ok_or_else(|| anyhow::anyhow!("missing season ID"))?;
        // Hierarchy is created before finalizing cast and artwork. New source
        // locks must allow their own values through on that first import.
        let series = f.series().await;
        let season = items::get_by_id(&f.pool, id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;
        for row in [&series, &season] {
            assert_eq!(row.locked_fields, json!(["Cast", "Images"]));
            assert_eq!(row.people[0]["Name"], "Actor A");
            assert!(row.image_tags["Primary"].is_string());
        }
        let local_cast = items::MediaItemUpdate {
            people: Some(json!([{"Name": "Local actor"}])),
            ..Default::default()
        };
        items::update_metadata(&f.pool, series.id, &local_cast).await?;
        crate::common::set_artwork(&f.pool, series.id, &[("Primary", "local")]).await;
        let curated = items::MediaItemUpdate {
            name: Some("Curated Volume".into()),
            is_locked: Some(true),
            provider_ids: Some(json!({"Tvdb": f.source.tvdb})),
            people: Some(json!([{"Name": "Curated Actor"}])),
            ..Default::default()
        };
        items::update_metadata(&f.pool, id, &curated).await?;
        crate::common::set_artwork(&f.pool, id, &[("Logo", "curated")]).await;
        let before = items::get_by_id(&f.pool, id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;
        let key = f.key_and_xmin(before.entity_id).await;
        // The write itself must still respect a lock acquired after cast selection.
        let write = items::MediaItemUpdate {
            name: Some("Stale".into()),
            ..Default::default()
        }
        .apply_unlocked(&f.pool, id)
        .await?;
        assert!(write.preserved_locked_target);
        f.import_episodes(episodes, 3).await;
        let reimported = f.series().await;
        assert_eq!(reimported.locked_fields, series.locked_fields);
        assert_eq!(reimported.people[0]["Name"], "Local actor");
        assert_eq!(reimported.image_tags["Primary"], "local");
        let after = items::get_by_id(&f.pool, id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;
        assert!(after.is_locked);
        assert_eq!(after.name, before.name);
        assert_eq!(after.people, before.people);
        assert_eq!(after.image_tags, before.image_tags);
        assert_eq!(after.provider_ids, before.provider_ids);
        assert_eq!(f.key_and_xmin(after.entity_id).await, key);
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL test database"]
    async fn finalization_redirect_to_a_locked_series_skips_artwork() -> anyhow::Result<()> {
        let f = Fixture::new(Scenario::LockedCollision).await;
        let library = f.seed_library().await;
        let mut survivor = empty_media_insert("Curated".into(), "Series", library);
        survivor.is_folder = true;
        survivor.is_synthetic = true;
        survivor.is_locked = true;
        survivor.provider_ids = json!({"Tvdb": f.source.tvdb});
        let (id, entity) = items::insert_migrated_item(&f.pool, &survivor).await?;
        crate::common::set_artwork(&f.pool, id, &[("Logo", "original")]).await;
        let before = f.key_and_xmin(entity).await;
        // The direct folder path wins in the physical pass. The collision
        // becomes visible only when the placeholder receives provider IDs.
        let mut placeholder = empty_media_insert("Scanned".into(), "Series", library);
        placeholder.is_folder = true;
        placeholder.is_synthetic = true;
        placeholder.path = Some(f.root.path().join("A").to_string_lossy().into_owned());
        items::insert(&f.pool, &placeholder).await?;

        let job_id = f.start().await;
        let job = wait_for_job_done(&f.app, &f.token, &job_id).await;
        assert_eq!(job["State"], "Completed", "{job}");
        assert_eq!(job["Failed"], 0, "{job}");
        assert!(!f.source.requests.lock().await.iter().any(|r| r == "Logo"));
        assert_eq!(f.hierarchy_counts().await, (2, 2));
        let actual = items::get_by_id(&f.pool, id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;
        assert_eq!(actual.name, survivor.name);
        assert_eq!(actual.people, survivor.people);
        assert_eq!(actual.image_tags, json!({"Logo":"original"}));
        assert_eq!(actual.provider_ids, survivor.provider_ids);
        assert_eq!(f.key_and_xmin(entity).await, before);
        for n in 1..=3 {
            let child = f.episode_at(library, n).await;
            assert_eq!(child.series_id, Some(id));
            assert_eq!(
                f.key_and_xmin(child.entity_id).await.0,
                content_for_alias(&f.pool, &format!("episode:tvdb:{}:s1:e{n}", f.source.tvdb))
                    .await
            );
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL test database"]
    async fn season_provider_collision_cannot_link_episodes_across_series() -> anyhow::Result<()> {
        let f = Fixture::new(Scenario::SeasonCollision).await;
        let folder = f.root.path().join("B/Season 01");
        tokio::fs::create_dir_all(&folder).await?;
        let path = folder.join("E2.mkv");
        tokio::fs::write(&path, b"episode B").await?;

        for _ in 0..2 {
            let id = f.start().await;
            let job = wait_for_job_done(&f.app, &f.token, &id).await;
            assert_eq!(job["State"], "Completed", "{job}");
            assert_eq!(job["Failed"], 0, "{job}");
            assert_eq!(job["Imported"], 6, "{job}");
            assert_eq!(f.hierarchy_counts().await, (4, 4));
            let library = f.library_id().await;
            let a = f.episode_at(library, 1).await;
            let b = items::get_by_path_projected(
                &f.pool,
                Some(library),
                &path.to_string_lossy(),
                items::MediaItemFields::default(),
            )
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;
            assert_ne!(a.series_id, b.series_id);
            assert_ne!(a.season_id, b.season_id);
            for (child, suffix) in [(&a, "A"), (&b, "B")] {
                let season = items::get_by_id(
                    &f.pool,
                    child
                        .season_id
                        .ok_or_else(|| anyhow::anyhow!("missing season ID"))?,
                )
                .await?
                .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;
                assert_eq!(child.parent_id, Some(season.id));
                assert_eq!(season.series_id, child.series_id);
                assert_eq!(season.parent_id, child.series_id);
                assert_eq!(season.name, format!("Volume {suffix}"));
                assert_eq!(
                    season.extra_data["LinlangEmbyImport"]["ItemId"],
                    format!("season-{}", suffix.to_lowercase())
                );
                if suffix == "A" {
                    assert_eq!(season.provider_ids["Tmdb"], format!("{}:1", f.source.tmdb));
                } else {
                    assert!(season.provider_ids.get("Tmdb").is_none());
                }
            }
        }
        Ok(())
    }

    async fn assert_distinct_seasons(numbered: bool) {
        let f = Fixture::new(Scenario::TwoSeasons { numbered }).await;
        let id = f.start().await;
        let job = wait_for_job_done(&f.app, &f.token, &id).await;
        assert_eq!(job["State"], "Completed", "{job}");
        assert_eq!(job["Failed"], 0, "{job}");
        assert_eq!(job["Imported"], 5, "{job}");
        assert_eq!(f.hierarchy_counts().await, (3, 3));
        let series = f.series().await;
        let mut season_ids = Vec::new();
        for n in 1..=2 {
            let episode = f.episode_at(series.library_id, n).await;
            let season_id = episode
                .season_id
                .unwrap_or_else(|| panic!("missing season ID"));
            season_ids.push(season_id);
            assert_eq!(episode.parent_id, Some(season_id));
            assert_eq!(episode.series_id, Some(series.id));
            assert_eq!(episode.parent_index_number, numbered.then_some(n));
            let season = items::get_by_id(&f.pool, season_id)
                .await
                .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
                .unwrap_or_else(|| panic!("missing fixture record"));
            assert_eq!(season.r#type, "Season");
            assert_eq!(season.series_id, Some(series.id));
            assert_eq!(season.parent_id, Some(series.id));
            assert_eq!(season.index_number, numbered.then_some(n));
            assert_eq!(season.name, format!("Volume {n}"));
            assert_eq!(season.overview, Some(format!("Overview {n}")));
            assert_eq!(
                season.extra_data["LinlangEmbyImport"]["ItemId"],
                format!("season-{n}")
            );
            if numbered {
                assert_eq!(
                    f.key_and_xmin(episode.entity_id).await.0,
                    content_for_alias(&f.pool, &format!("episode:tmdb:{}:s{n}:e1", f.source.tmdb))
                        .await
                );
            }
        }
        assert_ne!(season_ids[0], season_ids[1]);
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL test database"]
    async fn explicit_parents_use_distinct_prefetched_season_numbers() {
        assert_distinct_seasons(true).await;
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL test database"]
    async fn explicit_parents_keep_unnumbered_seasons_distinct() {
        assert_distinct_seasons(false).await;
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL test database"]
    async fn mixed_unnumbered_parents_keep_the_same_seasons_in_both_orders() -> anyhow::Result<()> {
        for explicit_first in [false, true] {
            let f = Fixture::new(Scenario::MixedUnnumbered { explicit_first }).await;
            let id = f.start().await;
            let job = wait_for_job_done(&f.app, &f.token, &id).await;
            assert_eq!(job["State"], "Completed", "{job}");
            assert_eq!(job["Failed"], 0, "{job}");
            assert_eq!(job["Imported"], 4, "{job}");
            assert_eq!(f.hierarchy_counts().await, (3, 3));

            let series = f.series().await;
            let implicit = f.episode_at(series.library_id, 1).await;
            let explicit = f.episode_at(series.library_id, 2).await;
            let folder = f.root.path().join("A/Season 01");
            assert_ne!(implicit.season_id, explicit.season_id);

            // Repeat the lookup with both seasons present and no cache.
            let lookup = async |server_id: &str, source_id: Option<&str>| {
                items::MigrationSeasonTarget::find_for_import(
                    &f.pool,
                    series.library_id,
                    series.id,
                    server_id,
                    source_id,
                    None,
                )
                .await
                .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
            };
            assert_eq!(lookup("another-server", Some("season-u")).await, None);
            for (episode, source_id) in [(&implicit, None), (&explicit, Some("season-u"))] {
                let target = lookup(&f.source.server_id, source_id)
                    .await
                    .ok_or_else(|| anyhow::anyhow!("missing unnumbered season target"))?;
                assert_eq!(target.index_number, None);
                let season_id = target.id;
                assert_eq!(episode.series_id, Some(series.id));
                assert_eq!(episode.season_id, Some(season_id));
                assert_eq!(episode.parent_id, Some(season_id));
                assert_eq!(episode.parent_index_number, None);
                let season = items::get_by_id(&f.pool, season_id)
                    .await?
                    .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;
                assert_eq!(season.r#type, "Season");
                assert_eq!(season.series_id, Some(series.id));
                assert_eq!(season.parent_id, Some(series.id));
                assert_eq!(season.index_number, None);
                if let Some(pid) = source_id {
                    assert_eq!(season.name, "Volume U");
                    assert_eq!(season.overview.as_deref(), Some("Explicit overview"));
                    assert_eq!(season.path.as_deref(), folder.to_str());
                    assert_eq!(
                        season.extra_data["LinlangEmbyImport"],
                        json!({"ServerId": f.source.server_id, "ItemId": pid})
                    );
                } else {
                    assert_eq!(season.name, "Season Unknown");
                    assert_eq!(season.overview, None);
                    assert_eq!(season.path, None);
                    assert!(season.extra_data.get("LinlangEmbyImport").is_none());
                }
            }
        }
        Ok(())
    }

    fn episode(n: i32, parent: &str, number: Option<i32>) -> Value {
        let mut item = json!({
            "Id": format!("ep-{n}"), "Type": "Episode", "SeriesId": "series-a",
            "ParentId": parent, "IndexNumber": n, "Path": format!("/tv/A/Season 01/E{n}.mkv")
        });
        if let Some(number) = number {
            item["ParentIndexNumber"] = json!(number);
        }
        item
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL test database"]
    async fn reimport_preserves_incomplete_credits_and_accepts_explicit_clear() -> anyhow::Result<()>
    {
        let f = Fixture::new(Scenario::Reimport).await;
        let mut item = episode(1, "season-u", Some(7));
        let cast = |id: &str| json!({"Id": id, "Name": id, "Type": "Actor"});
        item["RunTimeTicks"] = json!(24_000_000_000_i64);
        item["MediaSources"] = json!([{
            "Container":"mkv","Path":"/tv/A/Season 01/E1.mkv","Size":4096,
            "RunTimeTicks":27_000_000_000_i64,"Bitrate":20_000_000,
            "MediaStreams":[{"Type":"Video","Codec":"hevc","Width":3840,"Height":2160,"Index":0}]
        }]);
        item["Chapters"] = json!([{"MarkerType":"IntroEnd","StartPositionTicks":10000000}]);
        item["People"] = json!([cast("Casta"), cast("Castb")]);
        f.import_episodes(vec![item.clone()], 3).await;
        let library_id = f.library_id().await;
        let original = f.episode_at(library_id, 1).await;
        let before = original.people.clone();
        assert_eq!(before[1]["Name"], "Castb");
        let credits = || {
            sqlx::query_as::<_, (i64,i64)>(
            "SELECT person_id, xmin::text::bigint FROM person_credits WHERE entity_id=$1 ORDER BY ordinal"
        ).bind(original.entity_id).fetch_all(&f.pool)
        };
        let profile_stamps = || {
            sqlx::query_scalar::<_,i64>(
            "SELECT p.xmin::text::bigint FROM people p JOIN person_credits c ON c.person_id=p.id WHERE c.entity_id=$1 ORDER BY c.ordinal"
        ).bind(original.entity_id).fetch_all(&f.pool)
        };
        let profiles = profile_stamps().await?;
        let rows = credits().await?;
        assert_eq!(rows.len(), 2);
        f.import_episodes(vec![item.clone()], 3).await;
        assert_eq!(profile_stamps().await?, profiles);
        let version_stamps = || {
            sqlx::query_as::<_, (i64,i64,i64,i64)>(
            "SELECT v.xmin::text::bigint, e.xmin::text::bigint, v.run_time_ticks, v.intro_end_ticks
             FROM media_versions v JOIN media_entities e ON e.id=v.entity_id WHERE v.id=$1"
        ).bind(original.id).fetch_one(&f.pool)
        };
        let stable = version_stamps().await?;
        assert_eq!((stable.2, stable.3), (27_000_000_000, 10_000_000));
        f.import_episodes(vec![item.clone()], 3).await;
        assert_eq!(version_stamps().await?, stable);
        item["Chapters"][0]["StartPositionTicks"] = json!(20_000_000);
        f.import_episodes(vec![item.clone()], 3).await;
        let changed = version_stamps().await?;
        assert_ne!(changed.0, stable.0);
        assert_eq!(changed.1, stable.1);
        assert_eq!(changed.3, 20_000_000);
        f.import_episodes(vec![episode(1, "season-u", Some(7))], 3)
            .await;
        assert_eq!(credits().await?, rows);
        item["LockedFields"] = json!(["Cast"]);
        for id in ["unavailable", "missing"] {
            item["People"] = json!([cast("Casta"), cast(id)]);
            let mut other = episode(2, "season-u", Some(7));
            other["People"] = json!([cast("Casta")]);
            other["LockedFields"] = json!(["People"]);
            let job = f.run_episodes(vec![item.clone(), other]).await;
            assert_eq!(
                job["SummaryJson"]["Failures"][0]["Stage"], "people",
                "{job}"
            );
            assert_eq!(credits().await?, rows);
            let existing = f.episode_at(library_id, 1).await;
            assert_eq!(existing.people, before);
            assert_eq!(existing.locked_fields, json!([]));
            if id == "missing" {
                let other = f.episode_at(library_id, 2).await;
                assert_eq!(other.people[0]["Name"], "Casta");
                assert_eq!(other.locked_fields, json!(["People"]));
            } else {
                let path = f.root.path().join("A/Season 01/E2.mkv");
                assert!(
                    items::get_by_path_projected(
                        &f.pool,
                        Some(library_id),
                        &path.to_string_lossy(),
                        items::MediaItemFields::default(),
                    )
                    .await?
                    .is_none()
                );
            }
        }
        item.as_object_mut()
            .ok_or_else(|| anyhow::anyhow!("expected an object"))?
            .remove("LockedFields");
        item["People"] = json!([cast("Castb"), cast("Casta")]);
        f.import_episodes(vec![item.clone()], 3).await;
        let reordered = f.episode_at(library_id, 1).await;
        assert_eq!(reordered.people[0]["Name"], "Castb");
        assert_eq!(reordered.people[1]["Name"], "Casta");
        item["People"] = json!([]);
        item["LockedFields"] = json!(["Cast"]);
        f.import_episodes(vec![item.clone()], 3).await;
        let cleared = f.episode_at(library_id, 1).await;
        assert_eq!(cleared.people, json!([]));
        assert_eq!(cleared.locked_fields, json!(["Cast"]));
        assert!(credits().await?.is_empty());

        let invalid = items::MediaItemUpdate {
            name: Some("Must not be applied".into()),
            locked_fields: Some(json!(["Title", 7])),
            ..Default::default()
        };
        let observed_original =
            emby_db::repo::scrape_tracking::ObservedScrapeIdentity::from_row(&cleared)?;
        assert!(matches!(
            invalid
                .apply_imported_checked(
                    &f.pool,
                    items::MigrationMetadata {
                        observed: &observed_original,
                        physical: None,
                        number: None,
                        media: None,
                        chapters: None,
                        credits: &[],
                    },
                )
                .await,
            Err(emby_db::DbError::ValidationError(_))
        ));
        assert_eq!(f.episode_at(library_id, 1).await.name, original.name);

        // A local field lock protects both the value and the lock itself.
        // The same explicit clear above must now leave the cast untouched.
        let curated = items::MediaItemUpdate {
            name: Some("Local title".into()),
            people: Some(json!([{"Name":"Local actor","Type":"Actor"}])),
            locked_fields: Some(json!(["Title", "Cast"])),
            ..Default::default()
        };
        items::update_metadata(&f.pool, original.id, &curated).await?;
        let local_credits = credits().await?;
        assert_eq!(local_credits.len(), 1);
        item["Name"] = json!("Remote title");
        item["Overview"] = json!("First revision");
        item["LockedFields"] = json!([]);
        f.import_episodes(vec![item.clone()], 3).await;
        let updated = f.episode_at(library_id, 1).await;
        assert_eq!(updated.name, "Local title");
        assert_eq!(credits().await?, local_credits);
        assert_eq!(updated.locked_fields, json!(["Title", "Cast"]));
        assert_eq!(updated.overview.as_deref(), Some("First revision"));

        // Import a newly locked value once, without duplicating Title as Name.
        item["LockedFields"] = json!(["Name", "Overview"]);
        item["Overview"] = json!("Final revision");
        item["People"] = json!([cast("Casta")]);
        f.import_episodes(vec![item.clone()], 3).await;
        let merged = f.episode_at(library_id, 1).await;
        assert_eq!(merged.locked_fields, json!(["Title", "Cast", "Overview"]));
        assert_eq!(merged.overview.as_deref(), Some("Final revision"));
        item["Overview"] = json!("Must not replace");
        item.as_object_mut()
            .ok_or_else(|| anyhow::anyhow!("expected an object"))?
            .remove("LockedFields");
        f.import_episodes(vec![item], 3).await;
        let final_row = f.episode_at(library_id, 1).await;
        assert_eq!(final_row.name, "Local title");
        assert_eq!(final_row.overview, merged.overview);
        assert_eq!(final_row.locked_fields, merged.locked_fields);
        assert_eq!(credits().await?, local_credits);
        Ok(())
    }

    // The response has a complete HTTP body and valid 1x1 frame dimensions,
    // but there is no scan data.
    const JPEG_HEADER: &[u8] = b"\xff\xd8\xff\xc0\x00\x0b\x08\x00\x01\x00\x01\x01\x01\x11\x00";

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL test database"]
    async fn truncated_image_import_keeps_the_previous_poster() -> anyhow::Result<()> {
        use emby_db::repo::images::get_owner_image_path_and_tag;
        use emby_metadata::images::{decode_image_with_limits, read_image_dimensions_with_limits};
        assert_eq!(read_image_dimensions_with_limits(JPEG_HEADER)?, (1, 1));
        assert!(decode_image_with_limits(JPEG_HEADER).is_err());
        let mut f = Fixture::new(Scenario::Reimport).await;
        let mut item = episode(1, "season-u", Some(7));
        f.import_episodes(vec![item.clone()], 3).await;
        let row = f.episode_at(f.library_id().await, 1).await;
        const LOCAL_POSTER: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNg+M8AAAICAQB7CYF4AAAAAElFTkSuQmCC";
        let upload = f
            .app
            .post_auth(&format!("/Items/{}/Images/Primary", row.id), &f.token)
            .body(LOCAL_POSTER)
            .send()
            .await?;
        assert_eq!(upload.status(), StatusCode::NO_CONTENT);
        let slot = || get_owner_image_path_and_tag(&f.pool, "Entity", row.entity_id, "Primary", 0);
        let before = slot()
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;
        item["People"] = json!([]);
        item["LockData"] = json!(true);
        item["ImageTags"] = json!({"Logo":"valid","Primary":"truncated"});
        item["LockedFields"] = json!(["Images"]);
        let mut fresh = episode(2, "season-u", Some(7));
        fresh["People"] = json!([]);
        fresh["LockData"] = json!(true);
        fresh["ImageTags"] = json!({"Primary":"missing"});
        fresh["LockedFields"] = json!(["Images"]);
        f.posters_broken = true;
        let mut complete = episode(3, "season-u", Some(7));
        complete["People"] = json!([]);
        complete["LockData"] = json!(true);
        let job = f
            .run_episodes(vec![item.clone(), fresh.clone(), complete])
            .await;
        assert_eq!(job["Failed"], 2, "{job}");
        assert!(f.episode_at(row.library_id, 3).await.is_locked);
        assert_eq!(
            job["SummaryJson"]["Failures"][0]["Stage"], "artwork",
            "{job}"
        );
        assert_eq!(
            slot()
                .await?
                .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?,
            before
        );
        let bytes = tokio::fs::read(&before.0).await?;
        assert!(decode_image_with_limits(&bytes).is_ok());
        let partial = f.episode_at(row.library_id, 1).await;
        assert!(partial.image_tags["Logo"].is_string());
        assert_eq!(partial.locked_fields, json!([]));
        assert!(!partial.is_locked);
        let failed = f.episode_at(row.library_id, 2).await;
        assert!(failed.image_tags.get("Primary").is_none());
        assert_eq!(failed.locked_fields, json!([]));
        assert!(!failed.is_locked);

        f.posters_broken = false;
        f.import_episodes(vec![item.clone(), fresh], 4).await;
        let repaired = slot()
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;
        assert_ne!(repaired.1, before.1);
        assert_eq!(
            tokio::fs::read(&repaired.0).await?,
            STANDARD.decode(POSTER)?
        );
        for n in [1, 2] {
            let restored = f.episode_at(row.library_id, n).await;
            assert_eq!(restored.locked_fields, json!(["Images"]));
            assert!(restored.is_locked);
            assert_eq!(restored.image_tags["Primary"], repaired.1);
        }

        // Once locked, the corrupt source must no longer be fetched.
        f.posters_broken = true;
        item["LockedFields"] = json!([]);
        f.import_episodes(vec![item], 3).await;
        assert_eq!(
            slot()
                .await?
                .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?,
            repaired
        );
        Ok(())
    }

    fn reimport_order(parent: &str, existing_first: bool, old_number: Option<i32>) -> Vec<Value> {
        // Keep a new episode after the path match to detect a cache overwrite.
        let mut episodes = vec![
            episode(1, parent, old_number),
            episode(2, parent, None),
            episode(3, parent, None),
        ];
        if !existing_first {
            episodes.swap(0, 1);
        }
        episodes
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL test database"]
    async fn explicit_reimport_reuses_the_numbered_season_without_provider_ids()
    -> anyhow::Result<()> {
        for (existing_first, old_number) in [
            (false, Some(7)),
            (true, Some(7)),
            (false, None),
            (true, None),
        ] {
            let f = Fixture::new(Scenario::Reimport).await;
            f.import_episodes(vec![episode(1, "season-u", Some(7))], 3)
                .await;
            let series = f.series().await;
            let original = f.episode_at(series.library_id, 1).await;
            let season_id = original
                .season_id
                .ok_or_else(|| anyhow::anyhow!("missing season ID"))?;
            let season = items::get_by_id(&f.pool, season_id)
                .await?
                .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;
            assert_eq!(season.index_number, Some(7));
            assert_eq!(season.provider_ids, json!({}));
            assert_eq!(
                season.extra_data["LinlangEmbyImport"],
                json!({"ServerId": f.source.server_id, "ItemId": "season-u"})
            );

            if old_number.is_none() {
                // Reproduce an earlier incomplete import without a confirmed identity.
                sqlx::query("WITH c AS (INSERT INTO content_identities(type) VALUES ('Episode') RETURNING id)
                      UPDATE media_entities SET observed_season_number = NULL,
                         content_id = c.id FROM c WHERE media_entities.id = $1")
                .bind(original.entity_id)
                .execute(&f.pool)
                .await?;
            }
            f.import_episodes(reimport_order("season-u", existing_first, old_number), 5)
                .await;
            assert_eq!(f.hierarchy_counts().await, (2, 2));
            for n in 1..=3 {
                let row = f.episode_at(series.library_id, n).await;
                assert_eq!(row.series_id, Some(series.id));
                assert_eq!(row.season_id, Some(season_id));
                assert_eq!(row.parent_id, Some(season_id));
                assert_eq!(row.parent_index_number, Some(7));
                assert_eq!(
                    f.key_and_xmin(row.entity_id).await.0,
                    content_for_alias(&f.pool, &format!("episode:tmdb:{}:s7:e{n}", f.source.tmdb))
                        .await
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL test database"]
    async fn explicit_reimport_adds_a_season_number_in_both_episode_orders() -> anyhow::Result<()> {
        reimport_respects_locks_on_missing_season_numbers().await;
        for existing_first in [false, true] {
            let f = Fixture::new(Scenario::Reimport).await;
            f.import_episodes(vec![episode(1, "season-u", None)], 3)
                .await;
            let series = f.series().await;
            let first = f.episode_at(series.library_id, 1).await;
            let season_id = first
                .season_id
                .ok_or_else(|| anyhow::anyhow!("missing season ID"))?;
            let season = items::get_by_id(&f.pool, season_id)
                .await?
                .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;
            assert_eq!(season.index_number, None);
            assert_eq!(season.provider_ids, json!({}));
            assert_eq!(first.parent_index_number, None);

            let before = f.key_and_xmin(first.entity_id).await;
            let mut bad_insert = episode(2, "season-u", Some(7));
            bad_insert["Name"] = malformed_episode()["Name"].clone();
            for bad in [malformed_episode(), bad_insert] {
                let failed = f.run_episodes(vec![bad]).await;
                assert_eq!(failed["Failed"], 1, "{failed}");
                assert_eq!(failed["Imported"], 0, "{failed}");
                assert_eq!(f.key_and_xmin(first.entity_id).await, before);
            }
            let untouched = items::get_by_id(&f.pool, season_id)
                .await?
                .ok_or_else(|| anyhow::anyhow!("missing unnumbered season"))?;
            assert_eq!(untouched.index_number, None);

            let mut episodes = vec![
                episode(1, "season-u", None),
                episode(2, "season-u", Some(7)),
                episode(3, "season-u", None),
            ];
            if !existing_first {
                episodes.swap(0, 1);
            }
            f.import_episodes(episodes, 5).await;
            assert_eq!(f.hierarchy_counts().await, (2, 2));
            let updated = items::get_by_id(&f.pool, season_id)
                .await?
                .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;
            assert_eq!(updated.entity_id, season.entity_id);
            assert_eq!(updated.index_number, Some(7));
            assert_eq!(updated.provider_ids, json!({}));
            assert_eq!(
                updated.extra_data["LinlangEmbyImport"],
                json!({"ServerId": f.source.server_id, "ItemId": "season-u"})
            );
            assert_eq!(
                f.key_and_xmin(updated.entity_id).await.0,
                content_for_alias(&f.pool, &format!("season:tmdb:{}:s7", f.source.tmdb)).await
            );
            for n in 1..=3 {
                let child = f.episode_at(series.library_id, n).await;
                assert_eq!(child.parent_id, Some(season_id));
                assert_eq!(child.season_id, Some(season_id));
                assert_eq!(child.series_id, Some(series.id));
                assert_eq!(child.parent_index_number, Some(7));
                assert_eq!(
                    f.key_and_xmin(child.entity_id).await.0,
                    content_for_alias(&f.pool, &format!("episode:tmdb:{}:s7:e{n}", f.source.tmdb))
                        .await
                );
            }
        }
        Ok(())
    }

    async fn reimport_respects_locks_on_missing_season_numbers() {
        let f = Fixture::new(Scenario::Reimport).await;
        f.import_episodes(
            vec![episode(1, "season-u", None), episode(2, "season-u", None)],
            4,
        )
        .await;
        let series = f.series().await;
        let child = f.episode_at(series.library_id, 1).await;
        let season = items::get_by_id(
            &f.pool,
            child
                .season_id
                .unwrap_or_else(|| panic!("missing season ID")),
        )
        .await
        .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
        .unwrap_or_else(|| panic!("missing fixture record"));
        let set_locks = async |id: i64, locks: Value| {
            sqlx::query("UPDATE media_entities SET locked_fields=$2 WHERE id=$1")
                .bind(id)
                .bind(locks)
                .execute(&f.pool)
                .await
                .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
        };
        // The public projection coalesces the parent's number with the hint.
        // Check the stored hints separately, including an unlocked sibling.
        let numbers = async || {
            sqlx::query_as::<_, (Option<i32>, Option<i32>, Option<i32>)>(
                "SELECT season.index_number, a.observed_season_number, b.observed_season_number
                   FROM media_entities season
                   JOIN media_entities a ON a.tv_parent_id=season.id AND a.index_number=1
                   JOIN media_entities b ON b.tv_parent_id=season.id AND b.index_number=2
                  WHERE season.id=$1",
            )
            .bind(season.entity_id)
            .fetch_one(&f.pool)
            .await
            .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
        };
        set_locks(season.entity_id, json!(["Episode"])).await;
        set_locks(child.entity_id, json!(["parentIndexNumber"])).await;
        f.import_episodes(vec![episode(3, "season-u", Some(7))], 3)
            .await;
        assert_eq!(numbers().await, (None, None, None));

        set_locks(season.entity_id, json!([])).await;
        f.import_episodes(vec![episode(3, "season-u", Some(7))], 3)
            .await;
        assert_eq!(numbers().await, (Some(7), None, Some(7)));
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL test database"]
    async fn missing_series_id_uses_the_prefetched_parent_on_insert_and_path_match()
    -> anyhow::Result<()> {
        let f = Fixture::new(Scenario::Reimport).await;
        let mut item = episode(1, "season-u", Some(7));
        item.as_object_mut()
            .ok_or_else(|| anyhow::anyhow!("expected an object"))?
            .remove("SeriesId");
        f.import_episodes(vec![item.clone()], 3).await;
        let series = f.series().await;
        let child = f.episode_at(series.library_id, 1).await;
        assert_eq!(child.series_id, Some(series.id));
        assert_eq!(
            f.key_and_xmin(child.entity_id).await.0,
            content_for_alias(&f.pool, &format!("episode:tmdb:{}:s7:e1", f.source.tmdb)).await
        );
        assert_eq!(series.extra_data["LinlangEmbyImport"]["ItemId"], "series-a");
        assert_eq!(series.people[0]["Name"], "Actor A");

        // A path match alone must make the unlocked series eligible again.
        items::update_metadata(
            &f.pool,
            series.id,
            &items::MediaItemUpdate {
                name: Some("Stale".into()),
                ..Default::default()
            },
        )
        .await?;
        f.import_episodes(vec![item], 3).await;
        let refreshed = f.series().await;
        assert_eq!(refreshed.id, series.id);
        assert_eq!(refreshed.name, "Series A");
        let matched = f.episode_at(series.library_id, 1).await;
        assert_eq!(matched.id, child.id);
        assert_eq!(matched.series_id, child.series_id);
        assert_eq!(matched.season_id, child.season_id);
        assert_eq!(f.hierarchy_counts().await, (2, 2));
        Ok(())
    }

    fn malformed_episode() -> Value {
        let mut item = episode(1, "season-u", Some(7));
        item["Name"] = json!("Bro\0ken smb://user:pass@host/share?token=secret");
        item
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL test database"]
    async fn nul_failure_keeps_the_terminal_summary_and_the_next_valid_episode()
    -> anyhow::Result<()> {
        let f = Fixture::new(Scenario::Reimport).await;
        let job = f
            .run_episodes(vec![malformed_episode(), episode(2, "season-u", Some(7))])
            .await;
        assert_eq!(job["Failed"], 1, "{job}");
        assert_eq!(job["Processed"], 4, "{job}");
        assert_eq!(job["Imported"], 3, "{job}");
        let failures = job["SummaryJson"]["Failures"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("expected an array"))?;
        assert_eq!(failures.len(), 1);
        assert_eq!(failures[0]["Stage"], "metadata");
        assert_eq!(
            failures[0]["ItemName"],
            "Broken smb://***@host/share?token=[REDACTED]"
        );
        let stored = job.to_string();
        for forbidden in ["\\u0000", "user:pass", "secret"] {
            assert!(!stored.contains(forbidden), "{stored}");
        }
        let series = f.series().await;
        let valid = f.episode_at(series.library_id, 2).await;
        assert_eq!(valid.series_id, Some(series.id));
        assert_eq!(valid.extra_data["LinlangEmbyImport"]["ItemId"], "ep-2");
        let mut span = episode(2, "season-u", Some(7));
        span["IndexNumberEnd"] = json!(4);
        f.import_episodes(vec![span], 3).await;
        assert_eq!(
            f.episode_at(series.library_id, 2).await.index_number_end,
            Some(4)
        );
        f.import_episodes(vec![episode(2, "season-u", Some(7))], 3)
            .await;
        assert_eq!(
            f.episode_at(series.library_id, 2).await.index_number_end,
            None
        );
        let mut wrong = episode(2, "season-u", Some(7));
        wrong["Type"] = json!("Movie");
        let rejected = f.run_episodes(vec![wrong]).await;
        assert_eq!(rejected["Failed"], 1, "{rejected}");
        assert_eq!(rejected["Imported"], 0, "{rejected}");
        assert_eq!(f.episode_at(series.library_id, 2).await.r#type, "Episode");

        let direct = unique_tmdb().to_string();
        items::update_metadata(
            &f.pool,
            valid.id,
            &items::MediaItemUpdate {
                provider_ids: Some(json!({"Tmdb":direct})),
                locked_fields: Some(json!(["UniqueId"])),
                ..Default::default()
            },
        )
        .await?;
        let protected = f.episode_at(series.library_id, 2).await;
        assert_eq!(protected.provider_ids["Tmdb"], direct);
        // Exercise the locked writer independently of the migration DTO check.
        let span = items::MediaItemUpdate {
            index_number_end: Some(4),
            ..Default::default()
        };
        let observed_protected =
            emby_db::repo::scrape_tracking::ObservedScrapeIdentity::from_row(&protected)?;
        assert!(matches!(
            span.apply_imported_checked(
                &f.pool,
                items::MigrationMetadata {
                    observed: &observed_protected,
                    physical: None,
                    number: None,
                    media: None,
                    chapters: None,
                    credits: &[],
                },
            )
            .await,
            Err(emby_db::DbError::Conflict(_))
        ));
        let mut conflicting = episode(2, "season-u", Some(7));
        conflicting["IndexNumberEnd"] = json!(4);
        let rejected = f.run_episodes(vec![conflicting]).await;
        assert_eq!(rejected["Failed"], 1, "{rejected}");
        assert_eq!(rejected["Imported"], 0, "{rejected}");
        let after = f.episode_at(series.library_id, 2).await;
        assert_eq!(after.provider_ids, protected.provider_ids);
        assert_eq!(after.index_number, protected.index_number);
        assert_eq!(after.index_number_end, None);
        assert_eq!(after.content_id, protected.content_id);
        assert_eq!(after.entity_id, protected.entity_id);
        assert_eq!(f.hierarchy_counts().await, (2, 2));
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL test database"]
    async fn cancellation_after_metadata_failure_persists_the_sanitized_summary()
    -> anyhow::Result<()> {
        let f = Fixture::new(Scenario::CancelAfterFailure).await;
        let id = f.start().await;
        f.wait_paused().await;
        let response = f
            .app
            .post_auth(&format!("/Linlang/Import/Emby/{id}/Cancel"), &f.token)
            .send()
            .await?;
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let job = wait_for_job_done(&f.app, &f.token, &id).await;
        f.source.resume.notify_one();
        assert_eq!(job["State"], "Cancelled", "{job}");
        assert_eq!(job["Failed"], 1);
        assert_eq!(job["Imported"], 1);
        assert_eq!(job["SummaryJson"]["Failures"][0]["Stage"], "metadata");
        assert_eq!(
            job["SummaryJson"]["Failures"][0]["ItemName"],
            "Broken smb://***@host/share?token=[REDACTED]"
        );
        assert_eq!(f.hierarchy_counts().await, (2, 2));
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL test database"]
    async fn failed_first_episode_removes_new_parents_and_skips_finalization() {
        let f = Fixture::new(Scenario::Reimport).await;
        let job = f.run_episodes(vec![malformed_episode()]).await;
        assert_eq!(job["Failed"], 1, "{job}");
        assert_eq!(job["Imported"], 0, "{job}");
        assert_eq!(job["Skipped"], 2, "{job}");
        assert_eq!(job["Processed"], 3, "{job}");
        assert_eq!(job["SummaryJson"]["Failures"][0]["Stage"], "metadata");
        assert_eq!(f.hierarchy_counts().await, (0, 0));
        assert_eq!(
            *f.source.requests.lock().await,
            ["Series,Season", "Movie,Episode,Video"]
        );
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL test database"]
    async fn failed_first_episode_keeps_a_redirected_existing_series() -> anyhow::Result<()> {
        let f = Fixture::new(Scenario::Reimport).await;
        let library = f.seed_library().await;
        let mut seed = empty_media_insert("Curated".into(), "Series", library);
        seed.is_folder = true;
        seed.is_synthetic = true;
        seed.is_locked = true;
        seed.provider_ids = json!({"Tmdb": f.source.tmdb});
        let (id, entity) = items::insert_migrated_item(&f.pool, &seed).await?;
        let before = f.key_and_xmin(entity).await;
        let job = f.run_episodes(vec![malformed_episode()]).await;
        assert_eq!(job["Failed"], 1, "{job}");
        assert_eq!(job["Imported"], 0, "{job}");
        assert_eq!(job["Skipped"], 2, "{job}");
        assert_eq!(f.hierarchy_counts().await, (1, 1));
        assert_eq!(f.series().await.id, id);
        assert_eq!(f.key_and_xmin(entity).await, before);
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL test database"]
    async fn locked_physical_redirect_preserves_entity_but_imports_version_media_and_chapters()
    -> anyhow::Result<()> {
        let f = Fixture::new(Scenario::Reimport).await;
        let library = f.seed_library().await;
        let ep_tmdb = unique_tmdb().to_string();

        // Seed an existing locked Episode entity backed by a 1080p physical file.
        let existing_path = f.root.path().join("A/Season 01/E1-1080p.mkv");
        tokio::fs::write(&existing_path, b"1080p").await?;
        let mut seed = empty_media_insert("Curated Ep 1".into(), "Episode", library);
        seed.is_locked = true;
        seed.path = Some(existing_path.to_string_lossy().into_owned());
        seed.provider_ids = json!({"Tmdb": ep_tmdb});
        seed.run_time_ticks = Some(18_000_000_000);
        let (locked_ver_id, locked_entity_id) = items::insert_migrated_item(&f.pool, &seed).await?;
        let before_entity = f.key_and_xmin(locked_entity_id).await;

        // Migrate a second physical version (4K) matching the same TMDB ID with
        // full media streams, chapters, runtime, and conflicting catalog metadata.
        let mut incoming = json!({
            "Id": "ep-4k",
            "Name": "Incoming Overwrite Title",
            "Type": "Episode",
            "SeriesId": "series-a",
            "SeriesName": "Alpha",
            "ParentId": "season-u",
            "SeasonName": "Season 1",
            "ParentIndexNumber": 1,
            "IndexNumber": 1,
            "Path": "/tv/A/Season 01/E1.mkv",
            "ProviderIds": {"Tmdb": ep_tmdb, "Tvdb": "999999"},
            "RunTimeTicks": 27_000_000_000_i64,
            "ImageTags": {"Primary": "incoming-ep-tag"},
            "MediaSources": [{
                "Path": "/tv/A/Season 01/E1.mkv",
                "Container": "mkv",
                "Size": 4096,
                "Bitrate": 25_000_000,
                "RunTimeTicks": 27_000_000_000_i64,
                "MediaStreams": [
                    {"Type": "Video", "Codec": "hevc", "Width": 3840, "Height": 2160, "Index": 0},
                    {"Type": "Audio", "Codec": "aac", "Index": 1}
                ]
            }],
            "Chapters": [
                {"Name": "Opening", "StartPositionTicks": 0}
            ]
        });
        f.import_episodes(vec![incoming.clone()], 3).await;

        let incoming_row = f.episode_at(library, 1).await;
        assert_ne!(incoming_row.id, locked_ver_id);
        assert_eq!(incoming_row.entity_id, locked_entity_id);
        // Locked entity catalog metadata, provider IDs, canonical key, and artwork stay untouched.
        assert_eq!(incoming_row.name, "Curated Ep 1");
        assert!(incoming_row.is_locked);
        assert_eq!(incoming_row.provider_ids, json!({"Tmdb": ep_tmdb}));
        assert_eq!(incoming_row.image_tags, json!({}));
        assert_eq!(f.key_and_xmin(locked_entity_id).await.0, before_entity.0);
        // Incoming physical version receives its own runtime, streams, and chapters.
        assert_eq!(incoming_row.run_time_ticks, Some(27_000_000_000));
        assert_eq!(incoming_row.video_codec.as_deref(), Some("hevc"));
        assert_eq!(incoming_row.width, Some(3840));
        assert_eq!(incoming_row.media_streams.as_array().map(Vec::len), Some(2));
        assert_eq!(incoming_row.chapters.as_array().map(Vec::len), Some(1));
        // Original locked version keeps its own runtime untouched.
        let locked_ver = items::get_by_id(&f.pool, locked_ver_id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;
        assert_eq!(locked_ver.run_time_ticks, Some(18_000_000_000));

        // LockData alone permits file facts. Explicit field locks must still
        // protect an existing version when the same path is imported again.
        items::update_metadata(
            &f.pool,
            incoming_row.id,
            &items::MediaItemUpdate {
                locked_fields: Some(json!(["MediaStreams", "Chapters"])),
                ..Default::default()
            },
        )
        .await?;
        incoming["MediaSources"][0]["MediaStreams"][0]["Width"] = json!(1920);
        incoming["MediaSources"][0]["RunTimeTicks"] = json!(29_000_000_000_i64);
        incoming["Chapters"][0]["Name"] = json!("Replacement");
        // The seeded locked owner has no series or season. The path match
        // reimports the file alone, without associating unrelated parents.
        assert_eq!(incoming_row.series_id, None);
        assert_eq!(incoming_row.season_id, None);
        let job = f.run_episodes(vec![incoming]).await;
        assert_eq!(job["Failed"], 0, "{job}");
        assert_eq!(job["Imported"], 1, "{job}");
        assert_eq!(job["Skipped"], 2, "{job}");
        let protected = f.episode_at(library, 1).await;
        assert_eq!(protected.id, incoming_row.id);
        assert_eq!(protected.entity_id, locked_entity_id);
        assert_eq!(protected.media_streams, incoming_row.media_streams);
        assert_eq!(protected.media_sources, incoming_row.media_sources);
        assert_eq!(protected.run_time_ticks, incoming_row.run_time_ticks);
        assert_eq!(protected.chapters, incoming_row.chapters);
        Ok(())
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum PreviousSeason {
        Marked,
        Numbered,
        Physical,
        Eligible,
    }

    async fn seed_previous_season(f: &Fixture, previous: PreviousSeason) -> MediaItemRow {
        let first = match previous {
            PreviousSeason::Marked => episode(1, "season-u", None),
            PreviousSeason::Numbered => episode(1, "series-a", Some(7)),
            PreviousSeason::Physical | PreviousSeason::Eligible => episode(1, "series-a", None),
        };
        let imported = if previous == PreviousSeason::Marked {
            3
        } else {
            2
        };
        f.import_episodes(vec![first], imported).await;
        let original = f.episode_at(f.library_id().await, 1).await;
        if previous == PreviousSeason::Physical {
            let path = f.root.path().join("A/Season 01");
            sqlx::query("UPDATE media_versions SET path = $1, is_synthetic = FALSE WHERE id = $2")
                .bind(path.to_string_lossy().as_ref())
                .bind(
                    original
                        .season_id
                        .unwrap_or_else(|| panic!("missing season ID")),
                )
                .execute(&f.pool)
                .await
                .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
        }
        original
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL test database"]
    async fn implicit_reimport_uses_only_markerless_synthetic_unnumbered_seasons_in_both_orders()
    -> anyhow::Result<()> {
        for previous in [
            PreviousSeason::Marked,
            PreviousSeason::Numbered,
            PreviousSeason::Physical,
            PreviousSeason::Eligible,
        ] {
            for existing_first in [false, true] {
                let f = Fixture::new(Scenario::Reimport).await;
                let original = seed_previous_season(&f, previous).await;
                f.import_episodes(reimport_order("series-a", existing_first, None), 4)
                    .await;
                let existing = f.episode_at(original.library_id, 1).await;
                assert_eq!(existing.id, original.id);
                assert_eq!(existing.season_id, original.season_id);
                assert_eq!(existing.parent_index_number, original.parent_index_number);
                let target = items::MigrationSeasonTarget::find_for_import(
                    &f.pool,
                    original.library_id,
                    original
                        .series_id
                        .ok_or_else(|| anyhow::anyhow!("missing series ID"))?,
                    &f.source.server_id,
                    None,
                    None,
                )
                .await?
                .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;
                assert_eq!(target.index_number, None);
                let season = items::get_by_id(&f.pool, target.id)
                    .await?
                    .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;
                assert_eq!(season.name, "Season Unknown");
                assert!(season.extra_data.get("LinlangEmbyImport").is_none());
                let eligible = previous == PreviousSeason::Eligible;
                assert_eq!(
                    Some(target.id) == original.season_id,
                    eligible,
                    "{previous:?}, existing_first={existing_first}"
                );
                let counts = match previous {
                    PreviousSeason::Eligible => (2, 2),
                    PreviousSeason::Physical => (3, 2),
                    _ => (3, 3),
                };
                assert_eq!(f.hierarchy_counts().await, counts);
                for n in [2, 3] {
                    let row = f.episode_at(original.library_id, n).await;
                    assert_eq!(row.series_id, original.series_id);
                    assert_eq!(row.parent_id, Some(target.id));
                    assert_eq!(row.season_id, Some(target.id));
                    assert_eq!(row.parent_index_number, None);
                    crate::common::assert_no_alias(&f.pool, f.key_and_xmin(row.entity_id).await.0)
                        .await;
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL test database"]
    async fn cancellation_on_second_prefetch_page_leaves_no_hierarchy() -> anyhow::Result<()> {
        let f = Fixture::new(Scenario::CancelPrefetch).await;
        let id = f.start().await;
        f.wait_paused().await;
        let response = f
            .app
            .post_auth(&format!("/Linlang/Import/Emby/{id}/Cancel"), &f.token)
            .send()
            .await?;
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let job = wait_for_job_done(&f.app, &f.token, &id).await;
        f.source.resume.notify_one();
        assert_eq!(job["State"], "Cancelled", "{job}");
        assert_eq!(job["Processed"], 0);
        assert_eq!(job["Total"], 1);
        assert_eq!(
            *f.source.requests.lock().await,
            ["Series,Season", "Series,Season"]
        );
        assert_eq!(f.hierarchy_counts().await, (0, 0));
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL test database"]
    async fn failed_prefetch_page_records_one_error_and_finalizes_the_first_page()
    -> anyhow::Result<()> {
        let f = Fixture::new(Scenario::FailPrefetch).await;
        let id = f.start().await;
        let job = wait_for_job_done(&f.app, &f.token, &id).await;
        assert_eq!(job["State"], "Completed", "{job}");
        assert_eq!(job["Failed"], 1, "{job}");
        assert_eq!(job["Total"], 5);
        assert_eq!(job["Processed"], 5);
        let failures = job["SummaryJson"]["Failures"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("expected an array"))?;
        assert_eq!(failures.len(), 1);
        assert_eq!(failures[0]["Stage"], "library");
        assert_eq!(failures[0]["LibraryName"], "TV library");
        assert_eq!(failures[0]["ItemName"], "TV library");
        assert_eq!(failures[0]["ItemType"], "Library");
        assert!(
            failures[0]["Error"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("expected a string"))?
                .contains("500")
        );
        let series = f.series().await;
        assert_eq!(series.people[0]["Name"], "Actor A");
        f.episodes(series.id).await;
        Ok(())
    }
}

mod verified_playback {
    use super::*;
    use crate::common::{empty_media_insert, insert_test_library, insert_test_series_and_episodes};
    use chrono::DateTime;
    use emby_db::PgPool;
    use emby_db::repo::{
        items, playstate,
        user_data_key::{self, ResolvedMediaRef},
    };

    async fn fixture() -> (TestApp, PgPool, Uuid) {
        let app = TestApp::spawn().await;
        let pool = test_pool().await;
        let name = format!("migration_watch_{}", Uuid::new_v4().simple());
        let user = emby_db::repo::users::insert(&pool, &name, "", &json!({}), &json!({}))
            .await
            .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
        (app, pool, user)
    }

    async fn movie(pool: &PgPool, tmdb: &str) -> i64 {
        let name = format!("MigrationMovie_{}", Uuid::new_v4().simple());
        let library = insert_test_library(pool, &name, "movies").await;
        let mut row = empty_media_insert(name.clone(), "Movie", library);
        row.path = Some(format!("/media/{name}.mkv"));
        row.provider_ids = json!({"Tmdb": tmdb});
        items::insert(pool, &row)
            .await
            .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
    }

    fn watch(media_ref: ResolvedMediaRef) -> playstate::ImportedUserItemData {
        playstate::ImportedUserItemData {
            media_ref,
            played: true,
            play_count: 3,
            playback_position_ticks: 0,
            is_favorite: false,
            last_played_date: None,
            rating: None,
            hide_from_resume: None,
        }
    }

    async fn assert_rejected(pool: &PgPool, user: Uuid, reference: &ResolvedMediaRef) {
        let batch = [watch(reference.clone())];
        let stats = playstate::merge_imported_user_data_batch(pool, user, &batch)
            .await
            .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
        assert_eq!((stats.merged, stats.skipped, stats.deferred), (0, 1, 0));
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM user_item_data WHERE user_id = $1")
                .bind(user)
                .fetch_one(pool)
                .await
                .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"));
        assert_eq!(count, 0);
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL"]
    async fn test_emby_migration_rejects_disjoint_providers_and_changed_canonical_keys()
    -> anyhow::Result<()> {
        let (_app, pool, user) = fixture().await;
        let tmdb = unique_tmdb().to_string();
        let id = movie(&pool, &tmdb).await;
        let targets = user_data_key::migration_targets_for_versions(&pool, &[id]).await?;
        assert_eq!(
            targets[&id].content_id,
            crate::common::content_for_alias(&pool, &format!("movie:tmdb:{tmdb}")).await
        );
        let providers = vec![("tmdb".to_owned(), tmdb.clone())];
        let pinned = ResolvedMediaRef::local_target(
            targets[&id].clone(),
            "Movie".into(),
            providers.clone(),
            vec![],
            None,
            None,
            None,
        );

        // Re-identification keeps the version addressable under an unrelated IMDb ID.
        let imdb = format!("tt{}", unique_tmdb());
        items::apply_manual_identification_with_transfer(&pool, id, &json!({"Imdb":imdb}))
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;
        let checked = ResolvedMediaRef::local_checked(id, "Movie", providers);
        assert_rejected(&pool, user, &checked).await;
        assert_rejected(&pool, user, &pinned).await;

        // Even a matching provider cannot authorize a different canonical key.
        sqlx::query("INSERT INTO media_entity_provider_ids(entity_id,library_id,media_type,provider,external_id)
            SELECT entity_id,library_id,'Movie','tmdb',$2 FROM media_versions WHERE id=$1")
            .bind(id).bind(tmdb).execute(&pool).await?;
        assert_rejected(&pool, user, &pinned).await;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL"]
    async fn test_emby_migration_rechecks_episode_coordinates_and_parent_series()
    -> anyhow::Result<()> {
        let (_app, pool, user) = fixture().await;
        let name = format!("Show_{}", Uuid::new_v4().simple());
        let library = insert_test_library(&pool, &name, "tvshows").await;
        let tmdb = unique_tmdb();
        let (series, episodes) = insert_test_series_and_episodes(
            &pool,
            library,
            &name,
            tmdb,
            10_000_000_000,
            &[(0, 1, "Special")],
        )
        .await;
        let id = episodes[0];
        let targets = user_data_key::migration_targets_for_versions(&pool, &[id]).await?;
        let reference = ResolvedMediaRef::local_target(
            targets[&id].clone(),
            "Episode".into(),
            vec![],
            vec![("tmdb".into(), tmdb.to_string())],
            Some(0),
            Some(1),
            None,
        );

        // Leave the child's stored key untouched to test independent hierarchy checks.
        for (season, episode) in [(1, 1), (0, 2), (0, 1)] {
            sqlx::query(
                "UPDATE media_entities SET observed_season_number = $2, index_number = $3
                 WHERE id = (SELECT entity_id FROM media_versions WHERE id = $1)",
            )
            .bind(id)
            .bind(season)
            .bind(episode)
            .execute(&pool)
            .await?;
            if (season, episode) != (0, 1) {
                assert_rejected(&pool, user, &reference).await;
            }
        }
        sqlx::query("UPDATE media_entity_provider_ids SET provider='imdb',external_id='tt999'
                  WHERE entity_id=(SELECT entity_id FROM media_versions WHERE id=$1) AND provider='tmdb'")
            .bind(series).execute(&pool).await?;
        assert_rejected(&pool, user, &reference).await;

        sqlx::query("INSERT INTO media_entity_provider_ids(entity_id,library_id,media_type,provider,external_id)
            SELECT entity_id,library_id,'Series','tmdb',$2 FROM media_versions WHERE id=$1")
            .bind(series).bind(tmdb.to_string()).execute(&pool).await?;
        let stats =
            playstate::merge_imported_user_data_batch(&pool, user, &[watch(reference)]).await?;
        assert_eq!((stats.merged, stats.skipped), (1, 0));
        assert!(
            playstate::get(&pool, user, id)
                .await?
                .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?
                .played
        );
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL"]
    async fn conflicting_progress_or_ratings_abort_the_entire_content_merge() -> anyhow::Result<()>
    {
        let (_app, pool, user) = fixture().await;
        for (rating, into_existing) in [(true, true), (false, true), (true, false), (false, false)]
        {
            let from = crate::common::detached_content(&pool, "Movie").await;
            let other = crate::common::detached_content(&pool, "Movie").await;
            let target = if into_existing {
                other
            } else {
                crate::common::detached_content(&pool, "Movie").await
            };
            sqlx::query("INSERT INTO user_item_data(user_id,content_id,playback_position_ticks,rating,playback_position_updated_at)
               VALUES ($1,$2,120,4,now()),($1,$3,$4,$5,now()-interval '1 hour')")
              .bind(user).bind(from).bind(other).bind(if rating {120_i64} else {60})
              .bind(if rating {3_f32} else {4.0}).execute(&pool).await?;
            let snapshot = async || {
                sqlx::query_scalar::<_, Value>(
                    "SELECT to_jsonb(u) FROM user_item_data u WHERE user_id=$1 ORDER BY content_id",
                )
                .bind(user)
                .fetch_all(&pool)
                .await
                .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
            };
            let before = snapshot().await;
            let old = if into_existing {
                vec![from]
            } else {
                vec![from, other]
            };
            let result =
                user_data_key::merge_content_keys(&pool, &old, &vec![target; old.len()]).await;
            assert!(
                matches!(result, Err(emby_db::DbError::Conflict(_))),
                "{result:?}"
            );
            assert_eq!(before, snapshot().await);
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL"]
    async fn test_emby_migration_alias_promotion_preserves_undated_watch_and_favorite()
    -> anyhow::Result<()> {
        let (_app, pool, user) = fixture().await;
        let key = crate::common::detached_content(&pool, "Movie").await;
        let old = [
            crate::common::detached_content(&pool, "Movie").await,
            crate::common::detached_content(&pool, "Movie").await,
        ];
        sqlx::query(
            "INSERT INTO user_item_data (user_id, content_id, played, play_count, is_favorite)
             VALUES ($1, $2, FALSE, 0, TRUE), ($1, $3, TRUE, 3, FALSE)",
        )
        .bind(user)
        .bind(old[0])
        .bind(old[1])
        .execute(&pool)
        .await?;
        user_data_key::merge_content_keys(&pool, &old, &[key, key]).await?;
        let rows: Vec<(i64, bool, i32, bool)> = sqlx::query_as(
            "SELECT content_id, played, play_count, is_favorite
             FROM user_item_data WHERE user_id = $1",
        )
        .bind(user)
        .fetch_all(&pool)
        .await?;
        assert_eq!(rows, vec![(key, true, 3, true)]);
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL"]
    async fn test_emby_migration_alias_ties_use_source_count_and_newer_reset_wins()
    -> anyhow::Result<()> {
        let (_app, pool, user) = fixture().await;
        let mut old = Vec::new();
        for _ in 0..4 {
            old.push(crate::common::detached_content(&pool, "Movie").await);
        }
        let watched = crate::common::detached_content(&pool, "Movie").await;
        let reset = crate::common::detached_content(&pool, "Movie").await;
        let new = [watched, watched, reset, reset];
        sqlx::query(
            "INSERT INTO user_item_data
                (user_id, content_id, played, play_count, hide_from_resume,
                 last_played_date, playback_position_updated_at)
             VALUES ($1, $2, TRUE, 1, FALSE, NOW(), NOW()),
                    ($1, $3, TRUE, 3, TRUE, NOW(), NOW()),
                    ($1, $4, TRUE, 7, TRUE, NOW() - INTERVAL '1 day', NULL),
                    ($1, $5, FALSE, 0, FALSE, NULL, NOW())",
        )
        .bind(user)
        .bind(old[0])
        .bind(old[1])
        .bind(old[2])
        .bind(old[3])
        .execute(&pool)
        .await?;
        user_data_key::merge_content_keys(&pool, &old, &new).await?;
        let row: (i32, bool) = sqlx::query_as(
            "SELECT play_count, hide_from_resume FROM user_item_data
             WHERE user_id = $1 AND content_id = $2",
        )
        .bind(user)
        .bind(watched)
        .fetch_one(&pool)
        .await?;
        assert_eq!(row, (3, true));
        reset_watermark(&pool, user).await;
        Ok(())
    }

    async fn reset_watermark(pool: &PgPool, user: Uuid) -> DateTime<Utc> {
        sqlx::query_scalar(
            "SELECT playback_position_updated_at FROM user_item_data
             WHERE user_id = $1 AND NOT played AND play_count = 0
               AND playback_position_ticks = 0 AND last_played_date IS NULL
               AND NOT hide_from_resume",
        )
        .bind(user)
        .fetch_one(pool)
        .await
        .unwrap_or_else(|err| panic!("fixture operation failed: {err:?}"))
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL"]
    async fn test_emby_migration_delayed_start_and_progress_cannot_undo_reset() -> anyhow::Result<()>
    {
        let (_app, pool, user) = fixture().await;
        let id = movie(&pool, &unique_tmdb().to_string()).await;
        playstate::mark_unplayed(&pool, user, id).await?;
        let t30 = reset_watermark(&pool, user).await;
        let t10 = t30 - ChronoDuration::seconds(20);
        let t20 = t30 - ChronoDuration::seconds(10);
        playstate::record_playback_started(&pool, user, id, t10).await?;
        assert_eq!(reset_watermark(&pool, user).await, t30);
        playstate::record_playback_progress(&pool, user, id, 500_000_000, None, None, t20).await?;
        assert_eq!(reset_watermark(&pool, user).await, t30);

        // Concurrent starts on an active watch still count in either arrival order.
        let t50 = t30 + ChronoDuration::seconds(20);
        for time in [t50, t30 + ChronoDuration::seconds(10)] {
            playstate::record_playback_started(&pool, user, id, time).await?;
        }
        let row: (i32, DateTime<Utc>, DateTime<Utc>) = sqlx::query_as(
            "SELECT play_count, last_played_date, playback_position_updated_at
             FROM user_item_data WHERE user_id = $1",
        )
        .bind(user)
        .fetch_one(&pool)
        .await?;
        assert_eq!(row, (2, t50, t50));
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL"]
    async fn test_emby_migration_direct_zero_count_reset_blocks_older_watch() -> anyhow::Result<()>
    {
        let (_app, pool, user) = fixture().await;
        let id = movie(&pool, &unique_tmdb().to_string()).await;
        let old = Utc::now() - ChronoDuration::days(1);
        playstate::record_playback_started(&pool, user, id, old).await?;
        playstate::set_hide_from_resume(&pool, user, id, true).await?;
        playstate::update_from_user_data(&pool, user, id, Some(0), Some(false), None).await?;
        let partial = playstate::get(&pool, user, id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;
        assert_eq!(partial.play_count, 1);
        assert!(partial.last_played_date.is_some());
        playstate::update_from_user_data(&pool, user, id, Some(0), Some(false), Some(0)).await?;
        let reset = reset_watermark(&pool, user).await;
        assert!(reset > old);
        let mut imported = watch(ResolvedMediaRef::local(id));
        imported.last_played_date = Some(old);
        playstate::merge_imported_user_data_batch(&pool, user, &[imported]).await?;
        assert_eq!(reset_watermark(&pool, user).await, reset);
        Ok(())
    }
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn seaorm_replace_and_delete_preserve_shared_artwork_and_external_subtitles()
-> anyhow::Result<()> {
    use crate::common::{empty_media_insert, insert_test_library, wait_for_blocked_query};
    use emby_db::repo::{images, items, libraries};

    let pool = test_pool().await;
    let root = format!("/media/{}", Uuid::new_v4());
    let library = insert_test_library(&pool, &root, "tvshows").await;
    let tmdb = unique_tmdb();
    let mut series = empty_media_insert("Series".into(), "Series", library);
    series.is_folder = true;
    series.is_synthetic = true;
    series.provider_ids = json!({"Tmdb": tmdb.to_string(), "Imdb": format!("tt{tmdb}")});
    let (series_id, series_entity) = items::insert_migrated_item(&pool, &series).await?;
    let mut season = empty_media_insert("Season 1".into(), "Season", library);
    season.is_folder = true;
    season.is_synthetic = true;
    season.parent_id = Some(series_id);
    season.series_id = Some(series_id);
    season.index_number = Some(1);
    let (season_id, _) = items::insert_migrated_item(&pool, &season).await?;
    let mut episode = empty_media_insert("Episode 2".into(), "Episode", library);
    episode.parent_id = Some(season_id);
    episode.season_id = Some(season_id);
    episode.series_id = Some(series_id);
    episode.parent_index_number = Some(1);
    episode.index_number = Some(2);
    episode.path = Some(format!("{root}/S01E02.mkv"));
    episode.media_sources = json!([{"Id": "old"}, {"Id": "alternate"}]);
    let (episode_id, _) = items::insert_migrated_item(&pool, &episode).await?;
    let imported = items::get_by_id(&pool, episode_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;
    assert_eq!(
        imported.media_sources[0]["Id"],
        format!("mediasource_{episode_id}")
    );
    assert_eq!(
        imported.media_sources[1]["Id"],
        format!("mediasource_{episode_id}_1")
    );
    assert_eq!(imported.media_sources[1]["ItemId"], episode_id.to_string());

    for kind in ["Season", "Series"] {
        let cleanup =
            items::delete_orphaned_synthetic_tv_containers(&pool, library, kind, None).await?;
        assert!(cleanup.version_ids.is_empty());
    }
    let keys: std::collections::HashMap<i64, i64> = items::get_by_ids_projected(
        &pool,
        &[series_id, season_id, episode_id],
        items::MediaItemFields::BASIC,
    )
    .await?
    .into_iter()
    .map(|r| (r.id, r.content_id))
    .collect();
    assert_eq!(
        keys[&series_id],
        crate::common::content_for_alias(&pool, &format!("series:tmdb:{tmdb}")).await
    );
    assert_eq!(
        keys[&season_id],
        crate::common::content_for_alias(&pool, &format!("season:tmdb:{tmdb}:s1")).await
    );
    assert_eq!(
        keys[&episode_id],
        crate::common::content_for_alias(&pool, &format!("episode:tmdb:{tmdb}:s1:e2")).await
    );

    let fields = emby_core::media_info::ProbedMediaFields {
        media_streams: json!([{"Type": "Video", "Index": 0}]),
        media_sources: imported.media_sources,
        video_codec: Some("h264".into()),
        audio_codec: None,
        width: None,
        height: None,
        frame_rate: None,
        container: None,
        size: None,
        bitrate: None,
        run_time_ticks: Some(900_000),
        has_av_stream: true,
    };
    // Queue the scanner first so the probe must merge a newly committed
    // sidecar whose initial index collides with the probed video stream.
    let mut scan_row = items::get_scanner_items_by_paths(
        &pool,
        library,
        std::slice::from_ref(episode.path.as_ref().unwrap()),
    )
    .await?
    .pop()
    .ok_or_else(|| anyhow::anyhow!("missing scanner row"))?;
    let mut gate = pool.begin().await?;
    let gate_pid =
        sqlx::query_scalar("SELECT pg_backend_pid() FROM media_versions WHERE id = $1 FOR UPDATE")
            .bind(episode_id)
            .fetch_one(&mut *gate)
            .await?;
    let path = format!("{root}/S01E02.srt");
    let subtitles = [json!({
        "Type": "Subtitle", "IsExternal": true, "Index": 0, "Path": path
    })];
    let scanner_pool = pool.clone();
    let scanner = tokio::spawn(async move {
        let write = scan_row
            .apply_scan(
                &scanner_pool,
                items::ScanUpdate {
                    subtitles: Some((&subtitles, std::path::Path::new("/data/subtitles"))),
                    ..Default::default()
                },
            )
            .await?;
        Ok::<bool, emby_db::DbError>(write.is_some_and(|w| w.changed))
    });
    let (scanner_pid, query) = wait_for_blocked_query(&mut gate, gate_pid).await?;
    assert!(query.contains("FOR NO KEY UPDATE"), "{query}");
    let probe_pool = pool.clone();
    let observed = items::get_by_id(&pool, episode_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;
    let probe =
        tokio::spawn(
            async move { items::persist_probed_media(&probe_pool, &observed, &fields).await },
        );
    let (_, query) = wait_for_blocked_query(&mut gate, scanner_pid).await?;
    assert!(query.contains("FOR NO KEY UPDATE"), "{query}");
    gate.rollback().await?;
    assert!(scanner.await??);
    assert!(probe.await??);
    let probed = items::get_by_id(&pool, episode_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;
    assert_eq!(
        probed
            .media_streams
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("expected an array"))?
            .len(),
        2
    );
    assert_eq!(probed.media_streams[0]["Type"], "Video");
    assert_eq!(probed.media_streams[1]["Path"], path);
    assert_eq!(probed.media_streams[1]["IsExternal"], true);
    assert_eq!(probed.media_streams[1]["Index"], 1);
    let sources = probed
        .media_sources
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("expected an array"))?;
    assert_eq!(sources.len(), 2);
    for source in sources {
        assert_eq!(source["MediaStreams"], probed.media_streams);
    }

    let mut movie = empty_media_insert("Movie".into(), "Movie", library);
    movie.source_group = Some(root.clone());
    movie.path = Some(format!("{root}/alternate.mkv"));
    let (survivor, entity, _) = items::insert_with_status(&pool, &movie).await?;
    movie.path = Some(format!("{root}/primary.mkv"));
    movie.run_time_ticks = Some(900_000);
    let primary = items::insert(&pool, &movie).await?;
    let primary_version = async || {
        sqlx::query_scalar::<_, i64>("SELECT primary_version_id FROM media_entities WHERE id = $1")
            .bind(entity)
            .fetch_one(&pool)
            .await
    };
    assert_eq!(primary_version().await?, primary);
    let activity: i64 = sqlx::query_scalar(
        "INSERT INTO activity_log (name, type, item_id) VALUES ('Playing', 'Video', $1) RETURNING id",
    )
    .bind(primary)
    .fetch_one(&pool)
    .await?;
    let poster = format!("{root}/poster.jpg");
    for owner in [entity, series_entity] {
        images::upsert_owner_image(
            &pool, "Entity", owner, "Primary", 0, &poster, "shared", None, None, 128, "jpeg",
        )
        .await?;
    }

    // While the library blocks replacement, both versions must still be lockable.
    let mut barrier = pool.begin().await?;
    let pid = sqlx::query_scalar("SELECT pg_backend_pid() FROM libraries WHERE id = $1 FOR UPDATE")
        .bind(library)
        .fetch_one(&mut *barrier)
        .await?;
    movie.source_group = None;
    let (replacement, check) = tokio::join!(
        items::replace_version_with_insert(&pool, primary, &movie),
        async {
            let (_, query) = wait_for_blocked_query(&mut barrier, pid).await?;
            assert!(
                query.contains("libraries") && query.contains("FOR KEY SHARE"),
                "{query}"
            );
            sqlx::query("SELECT id FROM media_versions WHERE entity_id = $1 FOR UPDATE NOWAIT")
                .bind(entity)
                .execute(&mut *barrier)
                .await?;
            barrier.rollback().await?;
            Ok::<_, anyhow::Error>(())
        }
    );
    check?;
    let (new_id, _, created, cleanup) = replacement?;
    assert!(created);
    assert_eq!(cleanup.version_ids, [primary]);
    assert!(cleanup.entity_ids.is_empty() && cleanup.image_paths.is_empty());
    assert_eq!(primary_version().await?, survivor);
    let redirected: i64 =
        sqlx::query_scalar("DELETE FROM activity_log WHERE id = $1 RETURNING item_id")
            .bind(activity)
            .fetch_one(&pool)
            .await?;
    assert_eq!(redirected, survivor);
    let artwork = images::get_entity_artwork_paths(&pool, &[entity]).await?;
    assert_eq!(artwork[&(entity, false)], poster);
    let cleanup = items::delete(&pool, survivor).await?;
    assert_eq!(cleanup.entity_ids, [entity]);
    assert!(cleanup.image_paths.is_empty());

    items::delete_many(&pool, &[episode_id, new_id]).await?;
    let removed = items::delete_orphaned_synthetic_tv_containers(
        &pool,
        library,
        "Season",
        Some(&[season_id]),
    )
    .await?;
    assert_eq!(removed.version_ids, [season_id]);
    let removed = items::delete_orphaned_synthetic_tv_containers(
        &pool,
        library,
        "Series",
        Some(&[series_id]),
    )
    .await?;
    assert_eq!(removed.version_ids, [series_id]);
    assert_eq!(removed.image_paths, [poster]);
    libraries::delete(&pool, library).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn migrated_child_pins_library_before_parent_version() -> anyhow::Result<()> {
    use crate::common::{
        assert_metadata_serializes_with_delete, empty_media_insert, insert_test_library,
        test_pool_with_size,
    };
    use emby_db::repo::items;

    let pool = test_pool_with_size(3).await;
    let library =
        insert_test_library(&pool, &format!("migrate-{}", Uuid::new_v4()), "tvshows").await;
    let mut series = empty_media_insert("Show".into(), "Series", library);
    series.is_synthetic = true;
    series.is_folder = true;
    let parent = series.insert_migrated_with_status(&pool).await?.version_id;
    let mut episode = empty_media_insert("Episode".into(), "Episode", library);
    episode.parent_id = Some(parent);
    episode.series_id = Some(parent);
    episode.path = Some(format!("/{library}/episode.mkv"));
    assert_metadata_serializes_with_delete(&pool, parent, &[library], async {
        items::insert_migrated_item(&pool, &episode)
            .await
            .map(|_| ())
    })
    .await
}

async fn migrated_identity(
    pool: &emby_db::PgPool,
    entity_id: i64,
) -> Result<(Value, i64, Value), sqlx::Error> {
    sqlx::query_as(
        "SELECT e.provider_ids, e.content_id, (SELECT jsonb_object_agg(p.provider,p.external_id)
              FROM media_entity_provider_ids p WHERE p.entity_id=e.id)
         FROM catalog_entries e WHERE e.id=$1",
    )
    .bind(entity_id)
    .fetch_one(pool)
    .await
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn migration_shared_imdb_keeps_distinct_tmdb_movies_and_aliases_separate()
-> anyhow::Result<()> {
    use crate::common::{empty_media_insert, insert_test_library};
    use emby_db::repo::{libraries, users};

    let pool = test_pool().await;
    let suffix = unique_tmdb();
    let library = insert_test_library(&pool, &format!("shared-{suffix}"), "movies").await;
    let tmdb_a = format!("111{suffix}");
    let tmdb_b = format!("222{suffix}");
    let imdb = format!("ttShared{suffix}");
    let mut row = empty_media_insert("Original".into(), "Movie", library);
    row.path = Some(format!("/{suffix}/one.mkv"));
    row.provider_ids = json!({"Tmdb": tmdb_a, "Imdb": imdb});
    let first = row.insert_migrated_with_status(&pool).await?;

    // The first work owns this alias. A weaker match must never steal its state.
    let user = users::insert(
        &pool,
        &format!("shared-{suffix}"),
        "",
        &json!({}),
        &json!({}),
    )
    .await?;
    let alias =
        content_for_alias(&pool, &format!("movie:imdb:{}", imdb.to_ascii_lowercase())).await;
    sqlx::query("INSERT INTO user_item_data (user_id, content_id, play_count) VALUES ($1,$2,3)")
        .bind(user)
        .bind(alias)
        .execute(&pool)
        .await?;
    row.path = Some(format!("/{suffix}/two.mkv"));
    row.provider_ids = json!({"Tmdb": tmdb_b, "Imdb": imdb});
    let second = row.insert_migrated_with_status(&pool).await?;
    assert_ne!(first.entity_id, second.entity_id);
    assert_eq!(
        migrated_identity(&pool, first.entity_id).await?,
        (
            json!({"Tmdb": tmdb_a, "Imdb": imdb.to_ascii_lowercase()}),
            content_for_alias(&pool, &format!("movie:tmdb:{tmdb_a}")).await,
            json!({"tmdb": tmdb_a, "imdb": imdb.to_ascii_lowercase()}),
        )
    );
    assert_eq!(
        migrated_identity(&pool, second.entity_id).await?,
        (
            json!({"Tmdb": tmdb_b}),
            content_for_alias(&pool, &format!("movie:tmdb:{tmdb_b}")).await,
            json!({"tmdb": tmdb_b})
        )
    );
    let state: Vec<(i64, i32)> =
        sqlx::query_as("SELECT content_id, play_count FROM user_item_data WHERE user_id=$1")
            .bind(user)
            .fetch_all(&pool)
            .await?;
    assert_eq!(state, [(alias, 3)]);
    users::delete(&pool, user).await?;
    libraries::delete(&pool, library).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn migration_prefers_tmdb_owner_without_stealing_imdb() -> anyhow::Result<()> {
    use crate::common::{empty_media_insert, insert_test_library};
    use emby_db::repo::{libraries, users};

    let pool = test_pool().await;
    for (kind, synthetic) in [("Movie", false), ("Series", true)] {
        let suffix = Uuid::new_v4();
        let library = insert_test_library(
            &pool,
            &format!("priority-{suffix}"),
            if synthetic { "tvshows" } else { "movies" },
        )
        .await;
        let mut row = empty_media_insert("Original".into(), kind, library);
        row.is_synthetic = synthetic;
        row.is_folder = synthetic;
        row.path = (!synthetic).then(|| format!("/{suffix}/one.mkv"));
        row.provider_ids = json!({"Tmdb": suffix.to_string()});
        let first = row.insert_migrated_with_status(&pool).await?;
        row.path = (!synthetic).then(|| format!("/{suffix}/two.mkv"));
        row.provider_ids = json!({"Imdb": format!("tt{suffix}")});
        let second = row.insert_migrated_with_status(&pool).await?;
        assert_ne!(first.entity_id, second.entity_id);
        let user = users::insert(
            &pool,
            &format!("alias-{suffix}"),
            "",
            &json!({}),
            &json!({}),
        )
        .await?;
        let prefix = kind.to_ascii_lowercase();
        let imdb = format!("tt{suffix}");
        let imdb_key = content_for_alias(&pool, &format!("{prefix}:imdb:{imdb}")).await;
        let tvdb_key = seed_deferred_content(&pool, kind, &format!("{prefix}:tvdb:{suffix}")).await;
        sqlx::query("INSERT INTO user_item_data (user_id, content_id, play_count) VALUES ($1,$2,7), ($1,$3,3)")
            .bind(user)
            .bind(tvdb_key)
            .bind(imdb_key)
            .execute(&pool)
            .await?;
        row.path = (!synthetic).then(|| format!("/{suffix}/incoming.mkv"));
        row.provider_ids = json!({"Tmdb": suffix.to_string(), "Imdb": imdb});
        let attached = row.insert_migrated_with_status(&pool).await?;
        assert_eq!(attached.entity_id, first.entity_id);
        assert_eq!(attached.created, !synthetic);
        assert_eq!(attached.version_id == first.version_id, synthetic);
        let owner: i64 = sqlx::query_scalar("SELECT entity_id FROM media_versions WHERE id=$1")
            .bind(attached.version_id)
            .fetch_one(&pool)
            .await?;
        assert_eq!(owner, first.entity_id);
        assert_eq!(
            migrated_identity(&pool, first.entity_id).await?,
            (
                json!({"Tmdb": suffix.to_string()}),
                content_for_alias(&pool, &format!("{prefix}:tmdb:{suffix}")).await,
                json!({"tmdb": suffix.to_string()}),
            )
        );
        assert_eq!(
            migrated_identity(&pool, second.entity_id).await?,
            (json!({"Imdb": imdb}), imdb_key, json!({"imdb": imdb}))
        );

        // A local binding cannot steal a global alias from another content identity.
        row.path = (!synthetic).then(|| format!("/{suffix}/enriched.mkv"));
        row.provider_ids = json!({"Tmdb": suffix.to_string(), "Tvdb": suffix.to_string()});
        let enriched = row.insert_migrated_with_status(&pool).await?;
        assert_eq!(enriched.entity_id, first.entity_id);
        assert_eq!(enriched.created, !synthetic);
        assert_eq!(enriched.version_id == first.version_id, synthetic);
        assert!(!enriched.preserved_locked_target);
        let bindings: i64 =
            sqlx::query_scalar("SELECT count(*) FROM media_entity_provider_ids WHERE entity_id=$1")
                .bind(first.entity_id)
                .fetch_one(&pool)
                .await?;
        assert_eq!(bindings, 2);
        let state: Vec<(i64, i32)> = sqlx::query_as(
            "SELECT content_id, play_count FROM user_item_data WHERE user_id=$1 ORDER BY play_count",
        )
        .bind(user)
        .fetch_all(&pool)
        .await?;
        assert_eq!(state, [(imdb_key, 3), (tvdb_key, 7)]);
        assert_eq!(
            content_for_alias(&pool, &format!("{prefix}:tvdb:{suffix}")).await,
            tvdb_key
        );
        users::delete(&pool, user).await?;
        libraries::delete(&pool, library).await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn migration_season_ranks_only_matches_in_the_same_series() -> anyhow::Result<()> {
    use crate::common::{empty_media_insert, insert_test_library};
    use emby_db::repo::libraries;

    let pool = test_pool().await;
    let suffix = Uuid::new_v4().to_string();
    let library = insert_test_library(&pool, &format!("seasons-{suffix}"), "tvshows").await;
    let mut series = empty_media_insert("Show A".into(), "Series", library);
    series.is_folder = true;
    series.is_synthetic = true;
    let a = series.insert_migrated_with_status(&pool).await?;
    series.name = "Show B".into();
    series.path = None;
    let b = series.insert_migrated_with_status(&pool).await?;

    let mut season = empty_media_insert("Season 1".into(), "Season", library);
    season.is_folder = true;
    season.is_synthetic = true;
    season.index_number = Some(1);
    season.parent_id = Some(a.version_id);
    season.series_id = Some(a.version_id);
    season.provider_ids = json!({"Tmdb": suffix});
    let first = season.insert_migrated_with_status(&pool).await?;
    season.path = None;
    season.parent_id = Some(b.version_id);
    season.series_id = Some(b.version_id);
    season.provider_ids = json!({"Tvdb": suffix});
    let second = season.insert_migrated_with_status(&pool).await?;
    season.provider_ids = json!({"Tmdb": suffix, "Tvdb": suffix});
    let attached = season.insert_migrated_with_status(&pool).await?;
    assert_eq!(attached.version_id, second.version_id);
    assert!(!attached.created);
    assert_eq!(
        migrated_identity(&pool, first.entity_id).await?.0,
        json!({"Tmdb": suffix})
    );
    assert_eq!(
        migrated_identity(&pool, second.entity_id).await?.0,
        json!({"Tvdb": suffix})
    );
    libraries::delete(&pool, library).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn migration_duplicate_path_rolls_back_provider_attachment() -> anyhow::Result<()> {
    use crate::common::{empty_media_insert, insert_test_library};
    use emby_db::repo::{items, libraries};

    let pool = test_pool().await;
    let suffix = Uuid::new_v4();
    let library = insert_test_library(&pool, &format!("atomic-{suffix}"), "movies").await;
    let mut row = empty_media_insert("Original".into(), "Movie", library);
    row.path = Some(format!("/{suffix}/one.mkv"));
    row.provider_ids = json!({"Tmdb": suffix.to_string()});
    let first = row.insert_migrated_with_status(&pool).await?;
    row.path = Some(format!("/{suffix}/two.mkv"));
    row.provider_ids = json!({"Imdb": format!("tt{suffix}")});
    let second = row.insert_migrated_with_status(&pool).await?;
    assert_ne!(first.entity_id, second.entity_id);

    // Attach to the first movie at the second movie's path. The version
    // insert fails after the new presentation has already been inserted.
    row.provider_ids = json!({"Tmdb": suffix.to_string(), "Tvdb": suffix.to_string()});
    let err = row
        .insert_migrated_with_status(&pool)
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("accepted duplicate path"))?;
    assert_eq!(err.sqlstate_code().as_deref(), Some("23505"));
    assert!(!emby_db::repo::users::is_import_identity_conflict(&err));
    assert!(
        err.to_string()
            .contains("media_versions_library_path_unique"),
        "{err}"
    );
    let counts: (i64, i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM media_versions WHERE library_id=$1),
                (SELECT count(*) FROM media_presentations WHERE library_id=$1),
                (SELECT count(*) FROM media_entities WHERE library_id=$1),
                (SELECT count(*) FROM media_entity_provider_ids WHERE library_id=$1)",
    )
    .bind(library)
    .fetch_one(&pool)
    .await?;
    assert_eq!(counts, (2, 2, 2, 2));

    // UniqueId is the NFO alias of ProviderIds. Preserve both the canonical
    // binding and the playback identity while importing an unlocked title.
    let local = items::MediaItemUpdate {
        locked_fields: Some(json!(["UniqueId"])),
        ..Default::default()
    };
    items::update_metadata(&pool, first.version_id, &local).await?;
    let identity = migrated_identity(&pool, first.entity_id).await?;
    let mut incoming = items::MediaItemUpdate {
        provider_ids: Some(row.provider_ids.clone()),
        name: Some("Imported title".into()),
        locked_fields: Some(json!([])),
        ..Default::default()
    };
    let first_path = format!("/{suffix}/one.mkv");
    let (physical_first, observed_first) =
        items::migration_targets_by_paths(&pool, library, std::slice::from_ref(&first_path))
            .await?
            .pop()
            .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;
    incoming
        .apply_imported_checked(
            &pool,
            items::MigrationMetadata {
                observed: &observed_first,
                physical: Some(&physical_first),
                number: None,
                media: None,
                chapters: None,
                credits: &[],
            },
        )
        .await?;
    assert_eq!(migrated_identity(&pool, first.entity_id).await?, identity);
    let current = items::get_by_id(&pool, first.version_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;
    assert_eq!(current.name, "Imported title");
    assert_eq!(current.locked_fields, json!(["UniqueId"]));

    // A match to the second movie must not move the locked file to that owner.
    let (physical_current, observed_current) =
        items::migration_targets_by_paths(&pool, library, std::slice::from_ref(&first_path))
            .await?
            .pop()
            .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;
    incoming.provider_ids = Some(json!({"Imdb": format!("tt{suffix}")}));
    let preserved = incoming
        .apply_imported_checked(
            &pool,
            items::MigrationMetadata {
                observed: &observed_current,
                physical: Some(&physical_current),
                number: None,
                media: None,
                chapters: None,
                credits: &[],
            },
        )
        .await?;
    assert!(preserved.write.preserved_locked_target);
    let current = items::get_by_id(&pool, first.version_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("missing fixture record"))?;
    assert_eq!(current.entity_id, first.entity_id);
    assert_eq!(current.locked_fields, json!(["UniqueId"]));

    // A new path can join the movie, but cannot add the TVDB alias either.
    row.path = Some(format!("/{suffix}/three.mkv"));
    let attached = row.insert_migrated_with_status(&pool).await?;
    assert_eq!(attached.entity_id, first.entity_id);
    assert_ne!(attached.version_id, first.version_id);
    assert_eq!(migrated_identity(&pool, first.entity_id).await?, identity);
    let alias: Option<i64> =
        sqlx::query_scalar("SELECT content_id FROM content_keys WHERE data_key=$1")
            .bind(format!("movie:tvdb:{suffix}"))
            .fetch_optional(&pool)
            .await?;
    assert_eq!(alias, None);
    libraries::delete(&pool, library).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn migration_attachment_keeps_reidentified_imdb_history_isolated() -> anyhow::Result<()> {
    use crate::common::{empty_media_insert, insert_test_library};
    use emby_db::repo::{items, libraries, users};

    let pool = test_pool().await;
    let tmdb = unique_tmdb().to_string();
    let imdb = format!("tt{tmdb}");
    let library = insert_test_library(&pool, &format!("reidentify-{tmdb}"), "movies").await;
    let user = users::insert(
        &pool,
        &format!("reidentify-{tmdb}"),
        "",
        &json!({}),
        &json!({}),
    )
    .await?;
    let mut row = empty_media_insert("Original".into(), "Movie", library);
    row.path = Some(format!("/{tmdb}/original.mkv"));
    row.provider_ids = json!({"Imdb": imdb});
    let first = row.insert_migrated_with_status(&pool).await?;
    let old_key = content_for_alias(&pool, &format!("movie:imdb:{imdb}")).await;
    assert_eq!(migrated_identity(&pool, first.entity_id).await?.1, old_key);
    sqlx::query(
        "INSERT INTO user_item_data (user_id, content_id, play_count, played, is_favorite)
         VALUES ($1, $2, 3, true, true)",
    )
    .bind(user)
    .bind(old_key)
    .execute(&pool)
    .await?;

    // Manual replacement retains IMDb as a secondary provider but isolates
    // its old watch state. Neither kind of attachment may revive that state.
    let ids = json!({"Tmdb": tmdb, "Imdb": imdb});
    let identified =
        items::apply_manual_identification_with_transfer(&pool, first.version_id, &ids).await?;
    assert_eq!(identified.map(|v| v.version_id), Some(first.version_id));
    let (providers, key, _) = migrated_identity(&pool, first.entity_id).await?;
    assert_eq!(providers, ids);
    assert_eq!(
        key,
        content_for_alias(&pool, &format!("movie:tmdb:{tmdb}")).await
    );
    row.provider_ids = json!({"Tmdb": tmdb});
    for locked in [false, true] {
        if locked {
            sqlx::query("UPDATE media_entities SET is_locked = true WHERE id = $1")
                .bind(first.entity_id)
                .execute(&pool)
                .await?;
        }
        row.path = Some(format!("/{tmdb}/attached-{locked}.mkv"));
        let attached = row.insert_migrated_with_status(&pool).await?;
        assert_eq!(attached.entity_id, first.entity_id);
        assert_ne!(attached.version_id, first.version_id);
        assert_eq!(attached.preserved_locked_target, locked);
        let state: Vec<(i64, i32, bool, bool)> = sqlx::query_as(
            "SELECT content_id, play_count, played, is_favorite FROM user_item_data WHERE user_id=$1",
        )
        .bind(user)
        .fetch_all(&pool)
        .await?;
        assert_eq!(state, [(old_key, 3, true, true)]);
    }
    users::delete(&pool, user).await?;
    libraries::delete(&pool, library).await?;
    Ok(())
}
