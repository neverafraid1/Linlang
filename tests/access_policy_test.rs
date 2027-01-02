//! Module 1 contract tests: authorization defaults, session/WebSocket eviction,
//! case-normalized tag policies, and parental-rating/tag policy enforcement
//! across Counts, Favorite Persons, Playlists, and BoxSets.

use chrono::Utc;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::common::{TestApp, test_pool};

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL test database"]
async fn stream_limit_keeps_remote_playback_behind_server_urls() {
    use crate::common::{empty_media_insert, insert_test_library, with_isolated_app};
    use emby_db::repo::{items, playlists, users};

    with_isolated_app(|app, pool| async move {
        let remote = "https://media.invalid/film.mkv?token=source-secret";
        let library = insert_test_library(&pool, "Streams", "movies").await;
        let mut movie = empty_media_insert("Film".into(), "Movie", library);
        movie.path = Some("/media/film.strm".into());
        movie.strm_target = Some(remote.into());
        movie.container = Some("mkv".into());
        movie.size = Some(4096);
        movie.run_time_ticks = Some(60_000_000);
        movie.media_streams = json!([{"Type":"Video", "Codec":"h264", "Index":0}]);
        movie.media_sources = json!([{
            "Path":remote, "ProbePath":remote, "EncoderPath":remote,
            "RequiredHttpHeaders":{"Authorization":"source-secret"}
        }]);
        let item = items::insert(&pool, &movie).await.unwrap();
        let viewer = users::insert(
            &pool,
            "viewer",
            "",
            &json!({"SimultaneousStreamLimit":1}),
            &json!({}),
        )
        .await
        .unwrap();
        let (token, sid) = app.authenticate("viewer", "phone").await;
        let (other, unrestricted, _) = app.create_and_login_user(&pool, "other", false).await;
        let read = async |path: &str, token: &str| {
            let response = app.get_auth(path, token).send().await.unwrap();
            assert_eq!(response.status(), 200, "{path}");
            response.json::<Value>().await.unwrap()
        };
        let check = |dto: &Value| {
            let source = &dto["MediaSources"][0];
            assert_eq!(source["ItemId"], item.to_string(), "{dto}");
            assert_eq!(source["IsRemote"], true);
            assert_eq!(source["SupportsDirectPlay"], false);
            assert_eq!(source["SupportsDirectStream"], true);
            assert!(source.get("Path").is_none());
            assert!(!dto.to_string().contains("source-secret"));
        };

        // Cold detail, cached detail and explicit-fields detail share a policy,
        // while another viewer can still use the original source.
        let detail = format!("/Users/{viewer}/Items/{item}");
        check(&read(&detail, &token).await);
        check(&read(&detail, &token).await);
        check(&read(&format!("{detail}?Fields=MediaSources"), &token).await);
        let full = read(&format!("/Users/{other}/Items/{item}"), &unrestricted).await;
        assert_eq!(full["MediaSources"][0]["Path"], remote);
        assert_eq!(full["MediaSources"][0]["SupportsDirectPlay"], true);

        let playlist =
            playlists::insert_with_items(&pool, "Favorites", viewer, Some("Video"), &[item])
                .await
                .unwrap()
                .0;
        emby_db::repo::playstate::commit_report(
            &pool,
            emby_db::repo::playstate::ReportWrite {
                session_id: &sid,
                item_id: item,
                now_playing: emby_db::repo::playstate::NowPlaying::Start {
                    position: Some(100),
                    capabilities: None,
                },
                previous: None,
                history: None,
                activity: None,
                tracks: None,
            },
        )
        .await
        .unwrap();
        for path in [
            format!("/Items?Ids={item}&Fields=MediaSources&EnableUserData=false"),
            format!("/Users/{viewer}/Items?Ids={item}&Fields=MediaSources"),
            format!("/Playlists/{playlist}/Items?UserId={viewer}&Fields=MediaSources"),
            "/Sessions/PlayQueue".into(),
        ] {
            check(&read(&path, &token).await["Items"][0]);
        }
        let sessions = read(&format!("/Sessions?Id={sid}"), &token).await;
        check(&sessions[0]["NowPlayingItem"]);

        let playback = format!("/Items/{item}/PlaybackInfo");
        let info = read(&playback, &token).await;
        check(&info);
        let source = &info["MediaSources"][0];
        for key in ["DirectStreamUrl", "TranscodingUrl"] {
            let url = source[key].as_str().unwrap();
            assert!(url.starts_with('/'));
            assert!(url.contains(&format!(
                "PlaySessionId={}",
                info["PlaySessionId"].as_str().unwrap()
            )));
        }
        let unrestricted = read(&playback, &unrestricted).await;
        assert_eq!(unrestricted["MediaSources"][0]["Path"], remote);
    })
    .await;
}

/// Contract 1: A non-admin whose stored `users.policy` is a partial JSON omitting
/// `EnableContentDeletion` (e.g. after a partial `POST /Users/{id}/Policy`) must
/// be denied `DELETE /Items/{id}` with Emby's 400 `"Item cannot be deleted"`
/// response and must not delete the item or file; explicitly enabling
/// `EnableContentDeletion: true` must then allow deletion.
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn non_admin_with_partial_policy_cannot_delete_items() {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();

    let admin_name = format!("pol-admin-{suffix}");
    let user_name = format!("pol-user-{suffix}");
    let admin_id = emby_db::repo::users::insert(
        &pool,
        &admin_name,
        "",
        &json!({ "IsAdministrator": true, "EnableAllFolders": true }),
        &json!({}),
    )
    .await
    .unwrap();
    let user_id = emby_db::repo::users::insert(
        &pool,
        &user_name,
        "",
        &json!({ "IsAdministrator": false, "EnableAllFolders": true }),
        &json!({}),
    )
    .await
    .unwrap();

    let admin_token = app
        .authenticate_token(&admin_name, &format!("adm-{suffix}"))
        .await;

    // Simulate a partial policy update omitting EnableContentDeletion (e.g. setting BlockedTags)
    let update_resp = app
        .post(&format!("/Users/{user_id}/Policy"))
        .header("X-Emby-Token", &admin_token)
        .json(&json!({
            "IsAdministrator": false,
            "EnableAllFolders": true,
            "BlockedTags": ["Restricted"]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(update_resp.status(), 204);

    let user_token = app
        .authenticate_token(&user_name, &format!("usr-{suffix}"))
        .await;

    // Confirm GET /Users/{id} advertises EnableContentDeletion = false
    let user_dto: Value = app
        .get(&format!("/Users/{user_id}"))
        .header("X-Emby-Token", &user_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(user_dto["Policy"]["EnableContentDeletion"], false);

    let temp_dir = std::env::temp_dir().join(format!("linlang-mod1-del-{suffix}"));
    tokio::fs::create_dir_all(&temp_dir).await.unwrap();
    let media_path = temp_dir.join("protected.mkv");
    tokio::fs::write(&media_path, b"do-not-delete")
        .await
        .unwrap();

    let lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("Mod1 Movies {suffix}"),
        "movies",
        &json!([temp_dir.to_string_lossy()]),
        &json!({}),
    )
    .await
    .unwrap();

    let movie_id = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            name: format!("Protected Movie {suffix}"),
            sort_name: Some("protected movie".into()),
            item_type: "Movie".into(),
            library_id: lib_id,
            date_created: Utc::now(),
            path: Some(media_path.to_string_lossy().into_owned()),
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
    let movie_pub = movie_id;

    // Non-admin attempts to delete the item -> MUST be denied with Emby's 400
    // "Item cannot be deleted" response, and item + file MUST survive.
    let del_resp = app
        .delete(&format!("/Items/{movie_pub}"))
        .header("X-Emby-Token", &user_token)
        .send()
        .await
        .unwrap();
    assert_eq!(
        del_resp.status(),
        400,
        "Non-admin with partial policy omitting EnableContentDeletion must be denied item deletion"
    );
    assert_eq!(del_resp.text().await.unwrap(), "Item cannot be deleted");
    assert!(
        emby_db::repo::items::get_by_id(&pool, movie_id)
            .await
            .unwrap()
            .is_some(),
        "Movie row must still exist after denied delete"
    );
    assert!(
        tokio::fs::metadata(&media_path).await.is_ok(),
        "Media file on disk must still exist after denied delete"
    );

    // Explicitly granting EnableContentDeletion: true must allow deletion (204)
    let allow_resp = app
        .post(&format!("/Users/{user_id}/Policy"))
        .header("X-Emby-Token", &admin_token)
        .json(&json!({
            "IsAdministrator": false,
            "EnableAllFolders": true,
            "EnableContentDeletion": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(allow_resp.status(), 204);

    let allowed_del_resp = app
        .delete(&format!("/Items/{movie_pub}"))
        .header("X-Emby-Token", &user_token)
        .send()
        .await
        .unwrap();
    assert_eq!(
        allowed_del_resp.status(),
        204,
        "User explicitly granted EnableContentDeletion must be able to delete item"
    );
    assert!(
        emby_db::repo::items::get_by_id(&pool, movie_id)
            .await
            .unwrap()
            .is_none(),
        "Movie row should be deleted once EnableContentDeletion is granted"
    );

    // Cleanup
    let _ = emby_db::repo::items::delete(&pool, movie_id).await;
    let _ = emby_db::repo::libraries::delete(&pool, lib_id).await;
    let _ = emby_db::repo::users::delete(&pool, user_id).await;
    let _ = emby_db::repo::users::delete(&pool, admin_id).await;
    let _ = tokio::fs::remove_dir_all(&temp_dir).await;
}

/// Contract 2: Logging out a session or disabling a user must immediately terminate
/// any active WebSocket connection for that session (not keep it alive indefinitely).
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn revoked_or_disabled_session_closes_active_websocket() {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();

    let admin_name = format!("ws-admin-{suffix}");
    let user_name = format!("ws-user-{suffix}");
    let admin_id = emby_db::repo::users::insert(
        &pool,
        &admin_name,
        "",
        &json!({ "IsAdministrator": true, "EnableAllFolders": true }),
        &json!({}),
    )
    .await
    .unwrap();
    let user_id = emby_db::repo::users::insert(
        &pool,
        &user_name,
        "",
        &json!({ "IsAdministrator": false, "EnableAllFolders": true }),
        &json!({}),
    )
    .await
    .unwrap();

    // Case A: Logout closes active WebSocket immediately
    let dev_a = format!("ws-logout-{suffix}");
    let token_a = app.authenticate_token(&user_name, &dev_a).await;
    let mut ws_a = app
        .open_ws(&format!("/socket?api_key={token_a}&deviceId={dev_a}"))
        .await;

    let logout_resp = app
        .post("/Sessions/Logout")
        .header("X-Emby-Token", &token_a)
        .send()
        .await
        .unwrap();
    assert_eq!(logout_resp.status(), 204);

    ws_a.assert_closed().await;

    // Case B: Admin disabling user closes active WebSocket immediately
    let admin_token = app
        .authenticate_token(&admin_name, &format!("ws-adm-{suffix}"))
        .await;
    let dev_b = format!("ws-disable-{suffix}");
    let token_b = app.authenticate_token(&user_name, &dev_b).await;
    let mut ws_b = app
        .open_ws(&format!("/socket?api_key={token_b}&deviceId={dev_b}"))
        .await;

    let disable_resp = app
        .post(&format!("/Users/{user_id}/Policy"))
        .header("X-Emby-Token", &admin_token)
        .json(&json!({
            "IsAdministrator": false,
            "IsDisabled": true,
            "EnableAllFolders": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(disable_resp.status(), 204);

    ws_b.assert_closed().await;

    // Cleanup
    let _ = emby_db::repo::users::delete(&pool, user_id).await;
    let _ = emby_db::repo::users::delete(&pool, admin_id).await;
}

/// Contract 3: Uppercase / mixed-case `BlockedTags` in `UserPolicy` must work
/// identically in both series-scoped and global `/Shows/NextUp` for exclusive
/// (`IsTagBlockingModeInclusive: false`) and inclusive (`true`) modes.
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn uppercase_blocked_tags_enforced_in_next_up_exclusive_and_inclusive() {
    use emby_db::repo::{
        VisibilityPolicy,
        items::{TagAction, update_item_tags, visible_version_identity},
    };

    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();

    let excl_name = format!("nu-excl-{suffix}");
    let incl_name = format!("nu-incl-{suffix}");
    let excl_user_id = emby_db::repo::users::insert(
        &pool,
        &excl_name,
        "",
        &json!({
            "IsAdministrator": false,
            "EnableAllFolders": true,
            "BlockedTags": ["ADULT_ONLY"],
            "IsTagBlockingModeInclusive": false
        }),
        &json!({}),
    )
    .await
    .unwrap();
    let incl_user_id = emby_db::repo::users::insert(
        &pool,
        &incl_name,
        "",
        &json!({
            "IsAdministrator": false,
            "EnableAllFolders": true,
            "BlockedTags": ["FAMILY_OK"],
            "IsTagBlockingModeInclusive": true
        }),
        &json!({}),
    )
    .await
    .unwrap();

    let excl_token = app
        .authenticate_token(&excl_name, &format!("nu-e-{suffix}"))
        .await;
    let incl_token = app
        .authenticate_token(&incl_name, &format!("nu-i-{suffix}"))
        .await;

    let tv_lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("NextUp Policy TV {suffix}"),
        "tvshows",
        &json!(["/tmp/nu-policy-tv"]),
        &json!({}),
    )
    .await
    .unwrap();

    let now = Utc::now();
    let series_id = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            name: format!("Policy Show {suffix} 三体"),
            sort_name: Some(format!("policy show {suffix}")),
            item_type: "Series".into(),
            official_rating: Some("TV-MA".into()),
            library_id: tv_lib_id,
            date_created: now,
            is_folder: true,
            is_synthetic: true,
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
    let series_pub = series_id;

    let season_id = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            name: "Season 1 春夜".into(),
            sort_name: Some("season 1".into()),
            item_type: "Season".into(),
            library_id: tv_lib_id,
            parent_id: Some(series_id),
            series_id: Some(series_id),
            index_number: Some(1),
            date_created: now,
            is_folder: true,
            is_synthetic: true,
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
            extra_data: json!({ "SeriesName": format!("Policy Show {suffix} 三体") }),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let insert_ep = |idx: i32, tags: Value| {
        let suffix = suffix.clone();
        emby_db::repo::items::MediaItemInsert {
            name: format!("Episode {idx}"),
            original_title: (idx == 3).then(|| "月光".into()),
            sort_name: Some(format!("episode {idx:02}")),
            item_type: "Episode".into(),
            library_id: tv_lib_id,
            parent_id: Some(season_id),
            series_id: Some(series_id),
            season_id: Some(season_id),
            index_number: Some(idx),
            parent_index_number: Some(1),
            date_created: now,
            path: Some(format!("/tmp/nu-policy-tv/S01E{idx:02}-{suffix}.mkv")),
            media_sources: json!([]),
            media_streams: json!([]),
            provider_ids: json!({}),
            people: json!([]),
            genres: json!([]),
            studios: json!([]),
            tags,
            chapters: json!([]),
            external_urls: json!([]),
            remote_trailers: json!([]),
            locked_fields: json!([]),
            extra_data: if idx == 3 {
                json!({"SeriesName":format!("Policy Show {suffix} 三体"),"SeasonName":"Season 1 春夜"})
            } else {
                json!({})
            },
            ..Default::default()
        }
    };

    let ep1_id = emby_db::repo::items::insert(&pool, &insert_ep(1, json!(["Family_Ok"])))
        .await
        .unwrap();
    let ep2_id = emby_db::repo::items::insert(&pool, &insert_ep(2, json!(["Adult_Only"])))
        .await
        .unwrap();
    let ep3_id = emby_db::repo::items::insert(&pool, &insert_ep(3, json!(["Family_Ok"])))
        .await
        .unwrap();

    // The version, library and inherited series rating all constrain a hit.
    let content = crate::common::content_for_version(&pool, ep3_id).await;
    for (id, libraries, limit, expected) in [
        (ep3_id, vec![tv_lib_id], 9, Some(content)),
        (ep3_id, vec![tv_lib_id], 8, None),
        (ep3_id, vec![], 9, None),
        (ep3_id, vec![-1], 9, None),
        (-1, vec![tv_lib_id], 9, None),
    ] {
        let policy = VisibilityPolicy {
            parental_rating_limit: Some(limit),
            ..Default::default()
        };
        assert_eq!(
            visible_version_identity(&pool, id, &libraries, policy)
                .await
                .unwrap()
                .map(|(content, _)| content),
            expected
        );
    }

    let ep1_pub = ep1_id;
    let ep3_pub = ep3_id;
    let full_name = format!("nu-full-{suffix}");
    let full_id = emby_db::repo::users::insert(
        &pool,
        &full_name,
        "",
        &json!({"EnableAllFolders":true}),
        &json!({}),
    )
    .await
    .unwrap();
    let full_token = app
        .authenticate_token(&full_name, &format!("nu-f-{suffix}"))
        .await;
    crate::common::set_artwork(
        &pool,
        series_id,
        &[("Primary", "series-private"), ("Logo", "series-logo")],
    )
    .await;
    crate::common::set_artwork(&pool, ep3_id, &[("Primary", "episode-own")]).await;
    // Alternate cold and warm requests across a shared and a restricted viewer.
    for (ep, first_inclusive) in [(ep1_id, true), (ep3_id, false)] {
        for inclusive in [
            first_inclusive,
            !first_inclusive,
            first_inclusive,
            !first_inclusive,
        ] {
            let (uid, token) = if inclusive {
                (incl_user_id, &incl_token)
            } else {
                (full_id, &full_token)
            };
            let detail: Value = app
                .get(&format!("/Users/{uid}/Items/{ep}"))
                .header("X-Emby-Token", token)
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(detail["Id"], ep.to_string());
            assert_eq!(detail["SeriesId"], series_id.to_string());
            if inclusive {
                for field in [
                    "SeriesName",
                    "SeasonName",
                    "ParentLogoImageTag",
                    "ParentLogoItemId",
                    "SeriesPrimaryImageTag",
                ] {
                    assert!(detail[field].is_null(), "{field}: {detail}");
                }
            } else {
                assert_eq!(detail["SeriesName"], format!("Policy Show {suffix} 三体"));
                assert_eq!(detail["SeriesPrimaryImageTag"], "series-private");
                assert_eq!(detail["ParentLogoImageTag"], "series-logo");
            }
            if ep == ep3_id {
                assert_eq!(detail["ImageTags"]["Primary"], "episode-own");
            }
        }
    }

    // An episode's own title stays searchable. Its linked labels may only
    // contribute matches when the caller could see those same parents in detail.
    for (user, token, see_parents) in [
        (full_id, &full_token, true),
        (incl_user_id, &incl_token, false),
        (excl_user_id, &excl_token, true),
    ] {
        // Latest must never broaden a hidden folder or an episode to all libraries.
        for parent in [series_id, season_id, ep3_id] {
            for grouped in [true, false] {
                let url =
                    format!("/Users/{user}/Items/Latest?ParentId={parent}&GroupItems={grouped}");
                let values = app
                    .get_auth(&url, token)
                    .send()
                    .await
                    .unwrap()
                    .error_for_status()
                    .unwrap()
                    .json::<Vec<Value>>()
                    .await
                    .unwrap();
                if !see_parents || parent == ep3_id {
                    assert!(values.is_empty(), "{url}: {values:?}");
                } else if grouped {
                    assert_eq!(values.len(), 1, "{url}");
                    assert_eq!(values[0]["Id"], series_id.to_string());
                } else {
                    let visible_episode = ep3_id.to_string();
                    let restricted_episode = ep2_id.to_string();
                    assert!(
                        values.iter().any(|item| item["Id"] == visible_episode),
                        "{url}: {values:?}"
                    );
                    assert_eq!(
                        values.iter().any(|item| item["Id"] == restricted_episode),
                        user == full_id,
                        "{url}"
                    );
                }
            }
        }
        for term in ["月光", "yueguang", "Policy", "三体", "santi", "chunye"] {
            let expected = see_parents || matches!(term, "月光" | "yueguang");
            let url = format!(
                "/Users/{user}/Items?Recursive=true&ParentId={tv_lib_id}&IncludeItemTypes=Episode&SearchTerm={term}&Limit=1"
            );
            let response = app.get_auth(&url, token).send().await.unwrap();
            assert_eq!(response.status(), 200, "{url}");
            let page = response.json::<Value>().await.unwrap();
            assert_eq!(
                page["TotalRecordCount"],
                usize::from(expected),
                "{url} -> {page}"
            );
            if expected {
                assert_eq!(page["Items"][0]["Id"], ep3_id.to_string());
            } else {
                assert_eq!(page["Items"], json!([]));
            }
        }
    }
    // Both users finished Ep 1
    assert_eq!(
        app.post(&format!("/Users/{excl_user_id}/PlayedItems/{ep1_pub}"))
            .header("X-Emby-Token", &excl_token)
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        app.post(&format!("/Users/{incl_user_id}/PlayedItems/{ep1_pub}"))
            .header("X-Emby-Token", &incl_token)
            .send()
            .await
            .unwrap()
            .status(),
        200
    );

    // Exclusive user (blocks ADULT_ONLY) must skip Ep 2 and get Ep 3 in BOTH series and global NextUp
    let excl_series: Value = app
        .get(&format!(
            "/Shows/NextUp?UserId={excl_user_id}&SeriesId={series_pub}"
        ))
        .header("X-Emby-Token", &excl_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        excl_series["Items"][0]["Id"].as_str(),
        Some(ep3_pub.to_string().as_str()),
        "Series NextUp must exclude uppercase-configured BlockedTags (Ep 2) and pick Ep 3"
    );

    let excl_global: Value = app
        .get(&format!("/Shows/NextUp?UserId={excl_user_id}"))
        .header("X-Emby-Token", &excl_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let excl_global_ids: Vec<&str> = excl_global["Items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v["Id"].as_str())
        .collect();
    assert!(
        excl_global_ids.contains(&ep3_pub.to_string().as_str()),
        "Global NextUp must exclude uppercase BlockedTags and pick Ep 3, got {excl_global_ids:?}"
    );

    // Inclusive user (allows only FAMILY_OK) must match Ep 3 in BOTH series and global NextUp
    let incl_series: Value = app
        .get(&format!(
            "/Shows/NextUp?UserId={incl_user_id}&SeriesId={series_pub}"
        ))
        .header("X-Emby-Token", &incl_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        incl_series["Items"][0]["Id"].as_str(),
        Some(ep3_pub.to_string().as_str()),
        "Series NextUp inclusive mode with uppercase BlockedTags must return Ep 3"
    );

    let incl_global: Value = app
        .get(&format!("/Shows/NextUp?UserId={incl_user_id}"))
        .header("X-Emby-Token", &incl_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let incl_global_ids: Vec<&str> = incl_global["Items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v["Id"].as_str())
        .collect();
    assert!(
        incl_global_ids.contains(&ep3_pub.to_string().as_str()),
        "Global NextUp inclusive mode with uppercase BlockedTags must return Ep 3, got {incl_global_ids:?}"
    );

    // Warm the detail cache, then change the stored tag without an application purge.
    let url = format!("/Users/{incl_user_id}/Items/{ep3_id}");
    for _ in 0..2 {
        let reply = app.get_auth(&url, &incl_token).send().await.unwrap();
        assert_eq!(reply.status(), 200);
    }
    assert!(
        update_item_tags(&pool, ep3_id, TagAction::Delete, &["Family_Ok".into()])
            .await
            .unwrap()
    );
    let denied = app.get_auth(&url, &incl_token).send().await.unwrap();
    assert_eq!(denied.status(), 404);

    // Cleanup
    for id in [ep1_id, ep2_id, ep3_id, season_id, series_id] {
        let _ = emby_db::repo::items::delete(&pool, id).await;
    }
    let _ = emby_db::repo::libraries::delete(&pool, tv_lib_id).await;
    let _ = emby_db::repo::users::delete(&pool, full_id).await;
    let _ = emby_db::repo::users::delete(&pool, excl_user_id).await;
    let _ = emby_db::repo::users::delete(&pool, incl_user_id).await;
}

/// Contract 4: Parental-rating and tag-visibility policies must be enforced consistently
/// across `/Items/Counts`, `/Persons?IsFavorite=true`, `/Playlists/{id}/Items`,
/// and BoxSet visibility in `/Users/{id}/Items?IncludeItemTypes=BoxSet`.
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn parental_rating_and_tag_policies_enforced_across_counts_persons_playlists_and_boxsets() {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();

    let restricted_name = format!("pol-rest-{suffix}");
    let lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("Policy Scope Lib {suffix}"),
        "movies",
        &json!(["/tmp/policy-scope"]),
        &json!({}),
    )
    .await
    .unwrap();
    let lib_guid = lib_id.to_string();

    let restricted_id = emby_db::repo::users::insert(
        &pool,
        &restricted_name,
        "",
        &json!({
            "IsAdministrator": false,
            "EnableAllFolders": false,
            "EnabledFolders": [lib_guid],
            "MaxParentalRating": 5,
            "BlockedTags": ["BlockedTag"]
        }),
        &json!({}),
    )
    .await
    .unwrap();
    let restricted_token = app
        .authenticate_token(&restricted_name, &format!("rest-{suffix}"))
        .await;

    let actor_safe = format!("Safe Actor {suffix}");
    let actor_blocked = format!("Blocked Actor {suffix}");
    let safe_key = format!("name:{}", actor_safe.to_lowercase());
    let blocked_key = format!("name:{}", actor_blocked.to_lowercase());

    let now = Utc::now();
    // Safe movie: official_rating PG (rating value <= 5), untagged
    let safe_movie_id = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            name: format!("Safe Film {suffix}"),
            sort_name: Some("safe film".into()),
            item_type: "Movie".into(),
            library_id: lib_id,
            date_created: now,
            official_rating: Some("PG".into()),
            path: Some(format!("/tmp/policy-scope/safe-{suffix}.mkv")),
            container: Some("matroska".into()),
            run_time_ticks: Some(120_000_000),
            media_sources: json!([]),
            media_streams: json!([]),
            provider_ids: json!({}),
            people: json!([{ "Name": actor_safe, "Id": safe_key, "Type": "Actor" }]),
            genres: json!([]),
            studios: json!([]),
            tags: json!(["SafeTag"]),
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
    let safe_movie_pub = safe_movie_id;

    // Blocked movie #1: blocked by tag
    let tag_blocked_id = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            name: format!("Tag Blocked Film {suffix}"),
            sort_name: Some("tag blocked film".into()),
            item_type: "Movie".into(),
            library_id: lib_id,
            date_created: now,
            official_rating: Some("PG".into()),
            path: Some(format!("/tmp/policy-scope/tag-blocked-{suffix}.mkv")),
            media_sources: json!([]),
            media_streams: json!([]),
            provider_ids: json!({}),
            people: json!([{ "Name": actor_blocked, "Id": blocked_key, "Type": "Actor" }]),
            genres: json!([]),
            studios: json!([]),
            tags: json!(["BlockedTag"]),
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

    // Blocked movie #2: blocked by parental rating (R > 5)
    let rating_blocked_id = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            name: format!("Rating Blocked Film {suffix}"),
            sort_name: Some("rating blocked film".into()),
            item_type: "Movie".into(),
            library_id: lib_id,
            date_created: now,
            official_rating: Some("R".into()),
            path: Some(format!("/tmp/policy-scope/rating-blocked-{suffix}.mkv")),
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

    // A restricted cold read must never split the policy check from loading
    // the row, even for Movies. A later tag change must also deny a local hit.
    let detail = format!("/Users/{restricted_id}/Items/{safe_movie_id}");
    let response = app
        .get_auth(&detail, &restricted_token)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert!(
        app.state
            .media_cache
            .cached_shared_detail(safe_movie_id)
            .is_none()
    );
    for blocked in [tag_blocked_id, rating_blocked_id] {
        let response = app
            .get_auth(
                &format!("/Users/{restricted_id}/Items/{blocked}"),
                &restricted_token,
            )
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 404);
    }
    // Ensure canonical people rows exist and mark BOTH actors favorite for restricted user
    emby_db::repo::people::upsert_stubs(
        &pool,
        &[
            emby_db::repo::people::PersonStub {
                identity_key: safe_key.clone(),
                name: actor_safe.clone(),
                provider_ids: json!({}),
                image_url: None,
            },
            emby_db::repo::people::PersonStub {
                identity_key: blocked_key.clone(),
                name: actor_blocked.clone(),
                provider_ids: json!({}),
                image_url: None,
            },
        ],
    )
    .await
    .unwrap();
    let safe_person = emby_db::repo::people::get_by_identity(&pool, &safe_key)
        .await
        .unwrap()
        .unwrap();
    let blocked_person = emby_db::repo::people::get_by_identity(&pool, &blocked_key)
        .await
        .unwrap()
        .unwrap();
    for pid in [safe_person.id, blocked_person.id] {
        sqlx::query(
            r#"INSERT INTO user_person_data (user_id, person_id, is_favorite)
               VALUES ($1, $2, TRUE)
               ON CONFLICT (user_id, person_id) DO UPDATE SET is_favorite = TRUE"#,
        )
        .bind(restricted_id)
        .bind(pid)
        .execute(&pool)
        .await
        .unwrap();
    }

    // Create a shared BoxSet containing ONLY blocked movies
    let blocked_col_name = format!("Blocked BoxSet {suffix}");
    let blocked_col_id = emby_db::repo::collections::insert_with_items(
        &pool,
        &blocked_col_name,
        None,
        &[tag_blocked_id, rating_blocked_id],
        false,
    )
    .await
    .unwrap();

    // Create a playlist owned by restricted user containing safe + both blocked movies
    let playlist_id = emby_db::repo::playlists::insert(
        &pool,
        &format!("Mixed Playlist {suffix}"),
        restricted_id,
        Some("Video"),
    )
    .await
    .unwrap();
    emby_db::repo::playlists::add_items(
        &pool,
        playlist_id,
        &[safe_movie_id, tag_blocked_id, rating_blocked_id],
    )
    .await
    .unwrap();
    let playlist_pub = playlist_id;

    // 1. /Items/Counts must count only the 1 visible movie (not 3)
    let counts: Value = app
        .get(&format!("/Items/Counts?UserId={restricted_id}"))
        .header("X-Emby-Token", &restricted_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        counts["MovieCount"], 1,
        "/Items/Counts must enforce parental rating & tag policies (got {counts})"
    );

    // 2. /Persons?IsFavorite=true must include Safe Actor and exclude Blocked Actor
    let fav_persons: Value = app
        .get(&format!("/Persons?UserId={restricted_id}&IsFavorite=true"))
        .header("X-Emby-Token", &restricted_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let fav_names: Vec<&str> = fav_persons["Items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v["Name"].as_str())
        .collect();
    assert!(
        fav_names.contains(&actor_safe.as_str()),
        "Favorite persons must keep safe actor, got {fav_names:?}"
    );
    assert!(
        !fav_names.contains(&actor_blocked.as_str()),
        "Favorite persons must hide actors appearing solely in blocked titles, got {fav_names:?}"
    );

    // 3. /Playlists/{id}/Items must exclude blocked movies
    let load_playlist = async |bounds: &str| {
        app.get(&format!(
            "/Playlists/{playlist_pub}/Items?UserId={restricted_id}{bounds}"
        ))
        .header("X-Emby-Token", &restricted_token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap()
    };
    let playlist_items = load_playlist("").await;
    let basic = &playlist_items["Items"][0];
    assert_eq!(basic["Container"], "mkv");
    assert_eq!(basic["RunTimeTicks"], 120_000_000);
    for field in ["People", "Tags", "MediaSources"] {
        assert!(basic.get(field).is_none(), "unexpected {field}");
    }
    let detailed = load_playlist("&Fields=People,Tags&EnableImages=false").await;
    let item = &detailed["Items"][0];
    assert_eq!(item["PlaylistItemId"], basic["PlaylistItemId"]);
    assert_eq!(item["People"][0]["Name"], actor_safe);
    assert_eq!(item["Tags"], json!(["SafeTag"]));
    assert!(item.get("ImageTags").is_none());
    for bounds in ["&StartIndex=1&Limit=1", "&StartIndex=7&Limit=3", "&Limit=0"] {
        assert_eq!(
            load_playlist(bounds).await,
            json!({"TotalRecordCount": 1, "Items": []})
        );
    }
    assert_eq!(
        playlist_items["TotalRecordCount"], 1,
        "Playlist items must exclude tag-blocked and rating-blocked entries (got {playlist_items})"
    );
    assert_eq!(
        playlist_items["Items"][0]["Id"].as_str(),
        Some(safe_movie_pub.to_string().as_str())
    );

    let check_add = async |ids: &str, duplicates: bool, count: i32| {
        let info: Value = app
            .get(&format!(
                "/Playlists/{playlist_pub}/AddToPlaylistInfo?Ids={ids}"
            ))
            .header("X-Emby-Token", &restricted_token)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            info,
            json!({"ContainsDuplicates": duplicates, "ItemCount": count})
        );
    };
    let repeated = format!("{safe_movie_id},{safe_movie_id}");
    check_add("", false, 0).await;
    check_add(&safe_movie_id.to_string(), true, 1).await;
    check_add(&repeated, true, 2).await;

    // A write must enforce the same policy as playback and visible paging.
    for blocked in [tag_blocked_id, rating_blocked_id] {
        let response = app
            .post(&format!(
                "/Playlists/{playlist_pub}/Items?Ids={safe_movie_id},{blocked}"
            ))
            .header("X-Emby-Token", &restricted_token)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 404);
    }
    assert_eq!(
        emby_db::repo::playlists::get_visible_items_page_with_policy(
            &pool,
            playlist_id,
            &[lib_id],
            emby_db::repo::VisibilityPolicy::default(),
            0,
            100,
        )
        .await
        .unwrap()
        .len(),
        3
    );

    // Remove by occurrence, preview and append by media ID. Repetition
    // within the request alone does not count as a pre-existing duplicate.
    let entry = playlist_items["Items"][0]["PlaylistItemId"]
        .as_str()
        .unwrap();
    app.delete(&format!("/Playlists/{playlist_pub}/Items?EntryIds={entry}"))
        .header("X-Emby-Token", &restricted_token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    check_add(&repeated, false, 2).await;
    let added: Value = app
        .post(&format!("/Playlists/{playlist_pub}/Items?Ids={repeated}"))
        .header("X-Emby-Token", &restricted_token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(added["ItemAddedCount"], 2);
    check_add(&repeated, true, 2).await;

    let reopened = load_playlist("").await;
    assert_eq!(reopened["TotalRecordCount"], 2);
    let items = reopened["Items"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    for item in items {
        assert_eq!(item["Id"], safe_movie_pub.to_string());
    }
    assert_ne!(
        items[0]["PlaylistItemId"].as_str().unwrap(),
        items[1]["PlaylistItemId"].as_str().unwrap()
    );
    let projected = load_playlist("&Fields=Tags&EnableImages=false&EnableUserData=false").await;
    let projected_items = projected["Items"].as_array().unwrap();
    assert_eq!(projected_items.len(), 2);
    for (entry, original) in projected_items.iter().zip(items) {
        assert_eq!(entry["PlaylistItemId"], original["PlaylistItemId"]);
        assert_eq!(entry["RunTimeTicks"], 120_000_000);
        assert_eq!(entry["Container"], "mkv");
        assert_eq!(entry["Tags"], json!(["SafeTag"]));
        for key in ["ImageTags", "UserData", "People"] {
            assert!(entry.get(key).is_none(), "unexpected {key}");
        }
    }

    // 4. Browse hides fully blocked collections. Among visible collections,
    // only the viewer's own collection allows membership changes.
    let mut visible_collections = Vec::new();
    for (label, owner) in [("Shared", None), ("Owned", Some(restricted_id))] {
        let name = format!("{label} BoxSet {suffix}");
        let id = emby_db::repo::collections::insert_with_items(
            &pool,
            &name,
            owner,
            &[safe_movie_id],
            false,
        )
        .await
        .unwrap();
        visible_collections.push((id, name, owner.is_some()));
    }
    let boxsets: Value = app
        .get(&format!(
            "/Users/{restricted_id}/Items?IncludeItemTypes=BoxSet&Recursive=true&Fields=CanDelete"
        ))
        .header("X-Emby-Token", &restricted_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let boxset_names: Vec<&str> = boxsets["Items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v["Name"].as_str())
        .collect();
    assert!(
        !boxset_names.contains(&blocked_col_name.as_str()),
        "BoxSets whose members are all blocked must be hidden from restricted users, got {boxset_names:?}"
    );
    for (id, name, can_manage) in visible_collections {
        let entry = boxsets["Items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["Name"] == name)
            .expect("visible collection missing");
        assert_eq!(entry["CanDelete"], can_manage);
        assert!(entry.get("LinlangIsPrivateCollection").is_none());
        let _ = emby_db::repo::collections::delete(&pool, id).await;
    }

    use emby_db::repo::items::{TagAction, update_item_tags};
    assert_eq!(
        app.get_auth(&detail, &restricted_token)
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert!(
        update_item_tags(&pool, safe_movie_id, TagAction::Add, &["BlockedTag".into()])
            .await
            .unwrap()
    );
    assert_eq!(
        app.get_auth(&detail, &restricted_token)
            .send()
            .await
            .unwrap()
            .status(),
        404
    );

    // Cleanup
    let _ = emby_db::repo::playlists::delete(&pool, playlist_id).await;
    let _ = emby_db::repo::collections::delete(&pool, blocked_col_id).await;
    for id in [safe_movie_id, tag_blocked_id, rating_blocked_id] {
        let _ = emby_db::repo::items::delete(&pool, id).await;
    }
    let _ = emby_db::repo::libraries::delete(&pool, lib_id).await;
    let _ = emby_db::repo::users::delete(&pool, restricted_id).await;
}

/// Contract 5: A non-admin who owns a private collection (`CanDelete: true`)
/// must be able to delete their own collection via `DELETE /Items/{id}`, while
/// remaining forbidden from deleting shared server collections or another
/// user's private collection.
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn private_collection_owner_can_delete_own_collection_but_not_shared_or_others() {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();

    let owner_name = format!("col-owner-{suffix}");
    let other_name = format!("col-other-{suffix}");
    let owner_id = emby_db::repo::users::insert(
        &pool,
        &owner_name,
        "",
        &json!({ "IsAdministrator": false, "EnableAllFolders": true }),
        &json!({}),
    )
    .await
    .unwrap();
    let other_id = emby_db::repo::users::insert(
        &pool,
        &other_name,
        "",
        &json!({ "IsAdministrator": false, "EnableAllFolders": true }),
        &json!({}),
    )
    .await
    .unwrap();
    let owner_token = app
        .authenticate_token(&owner_name, &format!("col-own-{suffix}"))
        .await;

    let lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("Col Delete Lib {suffix}"),
        "movies",
        &json!(["/tmp/col-del-lib"]),
        &json!({}),
    )
    .await
    .unwrap();
    let movie_id = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            name: format!("Col Film {suffix}"),
            sort_name: Some("col film".into()),
            item_type: "Movie".into(),
            library_id: lib_id,
            date_created: Utc::now(),
            path: Some(format!("/tmp/col-del-lib/movie-{suffix}.mkv")),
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

    let created = app
        .post_auth(
            &format!("/Collections?Name=Owned-{suffix}&Ids={movie_id}"),
            &owner_token,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 200);
    let created: Value = created.json().await.unwrap();
    let owned_col_id: i64 = created["Id"].as_str().unwrap().parse().unwrap();
    assert_eq!(
        emby_db::repo::items::query_ordered_version_ids(
            &pool,
            &emby_db::repo::items::ItemQuery {
                collection_id: Some(owned_col_id),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
        vec![movie_id]
    );
    let shared_col_id = emby_db::repo::collections::insert_with_items(
        &pool,
        &format!("Shared Col {suffix}"),
        None,
        &[movie_id],
        false,
    )
    .await
    .unwrap();
    let other_col_id = emby_db::repo::collections::insert_with_items(
        &pool,
        &format!("Other Col {suffix}"),
        Some(other_id),
        &[movie_id],
        false,
    )
    .await
    .unwrap();

    let (admin_id, admin_token, _) = app
        .create_and_login_user(&pool, &format!("col-admin-{suffix}"), true)
        .await;
    let private = app
        .post_auth(
            &format!("/Collections?Name=Private-{suffix}&Ids={movie_id}"),
            &admin_token,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(private.status(), 200);
    let private: Value = private.json().await.unwrap();
    let private_id = private["Id"].as_str().unwrap();
    let browse = app
        .get_auth(
            &format!(
                "/Items?UserId={admin_id}&IncludeItemTypes=BoxSet&Recursive=true&Ids={private_id},{shared_col_id}&Fields=CanDelete,LinlangIsPrivateCollection"
            ),
            &admin_token,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(browse.status(), 200);
    let browse: Value = browse.json().await.unwrap();
    let rows = browse["Items"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    for (id, private) in [
        (private_id.to_owned(), true),
        (shared_col_id.to_string(), false),
    ] {
        let item = rows.iter().find(|row| row["Id"] == id).unwrap();
        assert_eq!(item["LinlangIsPrivateCollection"], private);
        if private {
            assert_eq!(item["CanDelete"], true);
        }
    }

    let owned_pub = owned_col_id;
    let shared_pub = shared_col_id;
    let other_pub = other_col_id;

    // 1. Owner cannot delete shared server collection -> 403
    let shared_del = app
        .delete(&format!("/Items/{shared_pub}"))
        .header("X-Emby-Token", &owner_token)
        .send()
        .await
        .unwrap();
    assert_eq!(shared_del.status(), 403);

    // 2. Owner cannot delete another user's private collection -> 403
    let other_del = app
        .delete(&format!("/Items/{other_pub}"))
        .header("X-Emby-Token", &owner_token)
        .send()
        .await
        .unwrap();
    assert_eq!(other_del.status(), 403);

    // 3. Owner CAN delete their own private collection -> 204
    let own_del = app
        .delete(&format!("/Items/{owned_pub}"))
        .header("X-Emby-Token", &owner_token)
        .send()
        .await
        .unwrap();
    assert_eq!(
        own_del.status(),
        204,
        "Private collection owner (advertised CanDelete=true) must be able to delete their own collection"
    );
    assert!(
        emby_db::repo::collections::get_by_id(&pool, owned_col_id)
            .await
            .unwrap()
            .is_none(),
        "Owned private collection must be removed from DB after 204"
    );

    // Cleanup
    let _ = emby_db::repo::collections::delete(&pool, private_id.parse().unwrap()).await;
    let _ = emby_db::repo::users::delete(&pool, admin_id).await;
    let _ = emby_db::repo::collections::delete(&pool, shared_col_id).await;
    let _ = emby_db::repo::collections::delete(&pool, other_col_id).await;
    let _ = emby_db::repo::items::delete(&pool, movie_id).await;
    let _ = emby_db::repo::libraries::delete(&pool, lib_id).await;
    let _ = emby_db::repo::users::delete(&pool, owner_id).await;
    let _ = emby_db::repo::users::delete(&pool, other_id).await;
}

/// Module 10 contract: MaxParentalRating and BlockedTags must be enforced
/// consistently across Person endpoints, TV folder counts/derived Played state,
/// and root library ChildCount (no cross-user cache leak).
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_module10_policy_scope_for_people_tv_counts_and_library_root_child_count() {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let now = Utc::now();

    let admin_name = format!("m10-admin-{suffix}");
    let restricted_name = format!("m10-restricted-{suffix}");
    let lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("M10 Policy Lib {suffix}"),
        "movies",
        &json!([format!("/tmp/m10-policy-{suffix}")]),
        &json!({}),
    )
    .await
    .unwrap();
    let tv_lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("M10 Policy TV {suffix}"),
        "tvshows",
        &json!([format!("/tmp/m10-policy-tv-{suffix}")]),
        &json!({}),
    )
    .await
    .unwrap();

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
    let restricted_id = emby_db::repo::users::insert(
        &pool,
        &restricted_name,
        "",
        &json!({
            "IsAdministrator": false,
            "EnableAllFolders": false,
            "EnabledFolders": [lib_id.to_string(), tv_lib_id.to_string()],
            "EnableContentDeletion": true,
            "MaxParentalRating": 5,
            "BlockedTags": ["restricted-tag"]
        }),
        &json!({}),
    )
    .await
    .unwrap();

    let admin_token = app
        .authenticate_token(&admin_name, &format!("dev-m10-adm-{suffix}"))
        .await;
    let restricted_token = app
        .authenticate_token(&restricted_name, &format!("dev-m10-rst-{suffix}"))
        .await;

    let safe_actor_key = format!("tmdb-m10-safe-{suffix}");
    let blocked_actor_key = format!("tmdb-m10-blocked-{suffix}");
    let safe_actor_name = format!("M10SafeActor {suffix}");
    let blocked_actor_name = format!("M10BlockedActor {suffix}");

    // Safe movie (G) + Blocked movie (R + blocked tag)
    let safe_movie_id = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            name: format!("M10 Safe Movie {suffix}"),
            sort_name: Some("m10 safe movie".into()),
            item_type: "Movie".into(),
            library_id: lib_id,
            date_created: now,
            official_rating: Some("G".into()),
            path: Some(format!("/tmp/m10-policy-{suffix}/safe.mkv")),
            people: json!([{"Id": safe_actor_key, "Name": safe_actor_name, "Type": "Actor"}]),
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
    let blocked_movie_id = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            name: format!("M10 Blocked Movie {suffix}"),
            sort_name: Some("m10 blocked movie".into()),
            item_type: "Movie".into(),
            library_id: lib_id,
            date_created: now,
            official_rating: Some("R".into()),
            path: Some(format!("/tmp/m10-policy-{suffix}/blocked.mkv")),
            people: json!([{"Id": blocked_actor_key, "Name": blocked_actor_name, "Type": "Actor"}]),
            tags: json!(["restricted-tag"]),
            media_sources: json!([]),
            media_streams: json!([]),
            provider_ids: json!({}),
            genres: json!([]),
            studios: json!([]),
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

    emby_db::repo::people::upsert_stubs(
        &pool,
        &[
            emby_db::repo::people::PersonStub {
                identity_key: safe_actor_key.clone(),
                name: safe_actor_name.clone(),
                provider_ids: json!({}),
                image_url: None,
            },
            emby_db::repo::people::PersonStub {
                identity_key: blocked_actor_key.clone(),
                name: blocked_actor_name.clone(),
                provider_ids: json!({}),
                image_url: None,
            },
        ],
    )
    .await
    .unwrap();
    let blocked_person = emby_db::repo::people::get_by_identity(&pool, &blocked_actor_key)
        .await
        .unwrap()
        .unwrap();

    // Series with 1 safe watched episode (G) + 1 blocked unwatched episode (R)
    let series_id = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            name: format!("M10 Policy Series {suffix}"),
            sort_name: Some("m10 policy series".into()),
            item_type: "Series".into(),
            library_id: tv_lib_id,
            is_folder: true,
            date_created: now,
            official_rating: Some("G".into()),
            path: Some(format!("/tmp/m10-policy-tv-{suffix}/show")),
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
            name: "Season 1".into(),
            sort_name: Some("season 01".into()),
            item_type: "Season".into(),
            library_id: tv_lib_id,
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
    let ep_safe = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            name: "Ep 1 Safe".into(),
            sort_name: Some("ep 01".into()),
            item_type: "Episode".into(),
            library_id: tv_lib_id,
            parent_id: Some(season_id),
            series_id: Some(series_id),
            season_id: Some(season_id),
            index_number: Some(1),
            parent_index_number: Some(1),
            official_rating: Some("G".into()),
            date_created: now,
            path: Some(format!("/tmp/m10-policy-tv-{suffix}/show/S01E01.mkv")),
            media_sources: json!([]),
            media_streams: json!([]),
            provider_ids: json!({}),
            run_time_ticks: Some(100),
            people: json!([{"Id": safe_actor_key, "Name": safe_actor_name, "Type": "Actor"}]),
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
    let ep_blocked = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            name: "Ep 2 Blocked".into(),
            sort_name: Some("ep 02".into()),
            item_type: "Episode".into(),
            library_id: tv_lib_id,
            parent_id: Some(season_id),
            series_id: Some(series_id),
            season_id: Some(season_id),
            index_number: Some(2),
            parent_index_number: Some(1),
            official_rating: Some("R".into()),
            tags: json!(["restricted-tag"]),
            date_created: now,
            path: Some(format!("/tmp/m10-policy-tv-{suffix}/show/S01E02.mkv")),
            media_sources: json!([]),
            media_streams: json!([]),
            provider_ids: json!({}),
            run_time_ticks: Some(300),
            people: json!([{"Id": blocked_actor_key, "Name": blocked_actor_name, "Type": "Actor"}]),
            genres: json!([]),
            studios: json!([]),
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
    emby_db::repo::playstate::mark_played(&pool, restricted_id, ep_safe, now)
        .await
        .unwrap();

    // 1. Blocked-only actor must NOT leak via /Users/{uid}/Items?IncludeItemTypes=Person,
    //    /Items?Ids={blocked_public_id}, /Persons/{name}, or /Users/{uid}/Items/{blocked_public_id}
    let user_people: Value = app
        .get(&format!(
            "/Users/{restricted_id}/Items?Recursive=true&IncludeItemTypes=Person"
        ))
        .header("X-Emby-Token", &restricted_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let user_people_names: Vec<&str> = user_people["Items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v["Name"].as_str())
        .collect();
    assert!(user_people_names.contains(&safe_actor_name.as_str()));
    assert!(
        !user_people_names.contains(&blocked_actor_name.as_str()),
        "Blocked-only actor leaked into /Users/{{uid}}/Items?IncludeItemTypes=Person: {user_people_names:?}"
    );

    let by_id: Value = app
        .get(&format!("/Items?Ids={}", blocked_person.id))
        .header("X-Emby-Token", &restricted_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        by_id["Items"].as_array().unwrap().len(),
        0,
        "Blocked-only actor leaked via /Items?Ids={{id}}"
    );

    let by_name_resp = app
        .get(&format!(
            "/Persons/{}?UserId={restricted_id}",
            blocked_actor_name.replace(' ', "%20")
        ))
        .header("X-Emby-Token", &restricted_token)
        .send()
        .await
        .unwrap();
    assert_ne!(
        by_name_resp.status(),
        200,
        "Blocked-only actor must be rejected on /Persons/{{name}} (Emby returns 500 not-found)"
    );

    let item_detail_resp = app
        .get(&format!(
            "/Users/{restricted_id}/Items/{}",
            blocked_person.id
        ))
        .header("X-Emby-Token", &restricted_token)
        .send()
        .await
        .unwrap();
    assert_eq!(
        item_detail_resp.status(),
        404,
        "Blocked-only actor must return 404 on /Users/{{uid}}/Items/{{person_id}}"
    );

    // Episode credits without portraits are omitted by the Emby projection.
    let safe_person = emby_db::repo::people::get_by_identity(&pool, &safe_actor_key)
        .await
        .unwrap()
        .unwrap();
    for person_id in [safe_person.id, blocked_person.id] {
        emby_db::repo::people::set_local_image_by_id(&pool, person_id, "portrait.jpg", "portrait")
            .await
            .unwrap();
    }
    // A series without its own cast or runtime must inherit only visible data.
    // Read as admin first so shared metadata cannot hide a policy leak.
    for (user, token, expected_cast, expected_runtime) in [
        (
            admin_id,
            &admin_token,
            vec![&safe_actor_name, &blocked_actor_name],
            200,
        ),
        (
            restricted_id,
            &restricted_token,
            vec![&safe_actor_name],
            100,
        ),
    ] {
        let detail: Value = app
            .get(&format!("/Users/{user}/Items/{series_id}"))
            .header("X-Emby-Token", token)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let results: Value = app.get(&format!(
            "/Users/{user}/Items?Recursive=true&IncludeItemTypes=Series&SearchTerm={suffix}&Fields=People&EnableUserData=false"
        ))
            .header("X-Emby-Token", token)
            .send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
        let series = &results["Items"][0];
        assert_eq!(series["Id"], series_id.to_string());
        for item in [&detail, series] {
            let names: Vec<_> = item["People"]
                .as_array()
                .unwrap()
                .iter()
                .map(|person| person["Name"].as_str().unwrap())
                .collect();
            assert_eq!(names, expected_cast);
        }
        assert_eq!(series["RunTimeTicks"], expected_runtime);
    }

    // 2. Series TV folder counts & derived Played filter must exclude blocked episodes
    let series_list: Value = app
        .get(&format!(
            "/Users/{restricted_id}/Items?Recursive=true&IncludeItemTypes=Series&IsPlayed=true&Fields=RecursiveItemCount"
        ))
        .header("X-Emby-Token", &restricted_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let series_items = series_list["Items"].as_array().unwrap();
    assert_eq!(
        series_items.len(),
        1,
        "Series with all VISIBLE episodes played must match IsPlayed=true (got {series_list})"
    );
    assert_eq!(
        series_items[0]["RecursiveItemCount"], 1,
        "Series RecursiveItemCount must exclude blocked episodes"
    );
    assert_eq!(
        series_items[0]["UserData"]["UnplayedItemCount"], 0,
        "Series UnplayedItemCount must exclude blocked episodes"
    );
    assert_eq!(
        series_items[0]["UserData"]["Played"], true,
        "Series Played must derive from visible episodes only"
    );

    // 3. Library root ChildCount: warm cache as admin (2 movies), then verify restricted user sees 1
    let admin_lib: Value = app
        .get(&format!("/Users/{admin_id}/Items/{lib_id}"))
        .header("X-Emby-Token", &admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(admin_lib["ChildCount"], 2);

    let restricted_lib: Value = app
        .get(&format!("/Users/{restricted_id}/Items/{lib_id}"))
        .header("X-Emby-Token", &restricted_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        restricted_lib["ChildCount"], 1,
        "Restricted user's library ChildCount must exclude blocked movies and never reuse admin's cached count"
    );

    // A visible folder is not authorization to change hidden descendants.
    let mark = format!("/Users/{restricted_id}/PlayedItems/{series_id}");
    for request in [app.delete(&mark), app.post(&mark)] {
        request
            .header("X-Emby-Token", &restricted_token)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        assert!(
            emby_db::repo::playstate::get(&pool, restricted_id, ep_blocked)
                .await
                .unwrap()
                .is_none()
        );
    }
    emby_db::repo::playstate::mark_played(&pool, restricted_id, ep_blocked, now)
        .await
        .unwrap();
    app.delete(&format!("/Users/{restricted_id}/PlayedItems/{season_id}"))
        .header("X-Emby-Token", &restricted_token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert!(
        emby_db::repo::playstate::get(&pool, restricted_id, ep_blocked)
            .await
            .unwrap()
            .unwrap()
            .played
    );
    assert!(
        !emby_db::repo::playstate::get(&pool, restricted_id, ep_safe)
            .await
            .unwrap()
            .is_some_and(|s| s.played)
    );
    for request in [
        app.get(&format!("/Items/{series_id}/DeleteInfo")),
        app.delete(&format!("/Items/{series_id}")),
        app.post(&format!(
            "/Items/{series_id}/DeleteVersion?DeleteParent=true"
        )),
        app.post(&format!("/Items/{series_id}/DeleteVersion")),
    ] {
        let response = request
            .header("X-Emby-Token", &restricted_token)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 400);
        assert_eq!(response.text().await.unwrap(), "Item cannot be deleted");
    }
    assert!(
        emby_db::repo::items::get_by_id(&pool, ep_safe)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        emby_db::repo::items::get_by_id(&pool, ep_blocked)
            .await
            .unwrap()
            .is_some()
    );

    // Cleanup
    for id in [
        ep_safe,
        ep_blocked,
        season_id,
        series_id,
        safe_movie_id,
        blocked_movie_id,
    ] {
        let _ = emby_db::repo::items::delete(&pool, id).await;
    }
    let _ = emby_db::repo::libraries::delete(&pool, lib_id).await;
    let _ = emby_db::repo::libraries::delete(&pool, tv_lib_id).await;
    let _ = emby_db::repo::users::delete(&pool, admin_id).await;
    let _ = emby_db::repo::users::delete(&pool, restricted_id).await;
}
