//! End-to-end PG19 regression tests covering P0 & P1 storage, schema, query,
//! visibility, multi-episode, and 7-table public ID hardening.

use crate::common::{
    empty_media_insert, insert_test_library, insert_test_series_and_episodes, set_artwork,
    with_isolated_app,
};
use chrono::{Duration, Utc};
use emby_core::state::MediaResourceKind;
use emby_db::repo::{
    collections, episode_catalog, items, playlists, playstate, resource_ids, users,
};
use serde_json::{Value, json};
use sqlx::Row;

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn p0_rating_inheritance_block_unrated_and_fail_closed_policy() {
    with_isolated_app(|app, pool| async move {
        let (_admin_id, admin_token, _) = app.create_and_login_user(&pool, "admin", true).await;
        let movie_lib = insert_test_library(&pool, "Movies", "movies").await;
        let tv_lib = insert_test_library(&pool, "Shows", "tvshows").await;

        // 1. Blank official_rating via edit is normalized to NULL and inherits
        //    parent Series TV-MA rating in both SQL and Rust paths; raw blank
        //    and malformed JSON arrays are rejected by migration 007 CHECKs.
        let mut rated_movie = empty_media_insert("Family Film".into(), "Movie", movie_lib);
        rated_movie.path = Some("/movies/family.mkv".into());
        rated_movie.official_rating = Some("PG".into());
        rated_movie.genres = json!(["Family"]);
        let rated_movie_id = items::insert(&pool, &rated_movie).await.unwrap();

        let mut unrated_movie = empty_media_insert("Unrated Indie".into(), "Movie", movie_lib);
        unrated_movie.path = Some("/movies/unrated.mkv".into());
        unrated_movie.official_rating = Some("   ".into()); // normalized to NULL on insert
        unrated_movie.genres = json!(["IndieOnly"]);
        let unrated_movie_id = items::insert(&pool, &unrated_movie).await.unwrap();
        set_artwork(&pool, unrated_movie_id, &[("Primary", "tag-unrated")]).await;

        let persisted_rating: Option<String> = sqlx::query_scalar(
            "SELECT e.official_rating FROM media_entities e
             JOIN media_versions v ON v.entity_id = e.id WHERE v.id = $1",
        )
        .bind(unrated_movie_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(persisted_rating, None);

        // Migration 007 CHECK constraints reject ASCII + Unicode blank official_rating and bad JSONB arrays.
        for blank in ["   ", "\u{3000}\u{00A0}\u{2003}"] {
            let blank_err = sqlx::query(
                "UPDATE media_entities SET official_rating = $1
                 WHERE id = (SELECT entity_id FROM media_versions WHERE id = $2)",
            )
            .bind(blank)
            .bind(unrated_movie_id)
            .execute(&pool)
            .await
            .unwrap_err();
            assert_eq!(
                blank_err
                    .as_database_error()
                    .and_then(|e| e.code())
                    .as_deref(),
                Some("23514"),
                "expected CHECK violation for blank official_rating {blank:?}, got {blank_err}"
            );
        }
        let trimmed_ws: String =
            sqlx::query_scalar("SELECT public.linlang_trim_ws($1)")
                .bind("\u{3000}\u{00A0}PG-13\u{2009}")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(trimmed_ws, "PG-13");

        let bad_tags_err = sqlx::query(
            "UPDATE media_entities SET tags = '[123]'::jsonb
             WHERE id = (SELECT entity_id FROM media_versions WHERE id = $1)",
        )
        .bind(unrated_movie_id)
        .execute(&pool)
        .await
        .unwrap_err();
        assert_eq!(
            bad_tags_err
                .as_database_error()
                .and_then(|e| e.code())
                .as_deref(),
            Some("23514")
        );

        // Series rated TV-MA with an Episode whose own rating is cleared via HTTP edit.
        let (ma_series_id, ma_eps) = insert_test_series_and_episodes(
            &pool,
            tv_lib,
            "Mature Show",
            910001,
            100_000_000,
            &[(1, 1, "Pilot")],
        )
        .await;
        let ma_ep_id = ma_eps[0];
        sqlx::query(
            "UPDATE media_entities SET official_rating = 'TV-MA'
             WHERE id = (SELECT entity_id FROM media_versions WHERE id = $1)",
        )
        .bind(ma_series_id)
        .execute(&pool)
        .await
        .unwrap();
        // Give episode own PG rating first, then explicitly clear via blank OfficialRating.
        sqlx::query(
            "UPDATE media_entities SET official_rating = 'PG'
             WHERE id = (SELECT entity_id FROM media_versions WHERE id = $1)",
        )
        .bind(ma_ep_id)
        .execute(&pool)
        .await
        .unwrap();
        let edit_resp = app
            .post_auth(&format!("/Items/{ma_ep_id}"), &admin_token)
            .json(&json!({ "OfficialRating": "  " }))
            .send()
            .await
            .unwrap();
        assert!(
            edit_resp.status().is_success(),
            "edit failed: {edit_resp:?}"
        );

        let (unrated_series_id, _) = insert_test_series_and_episodes(
            &pool,
            tv_lib,
            "Unrated Show",
            910002,
            100_000_000,
            &[(1, 1, "Episode 1")],
        )
        .await;

        // 2. Restricted user: MaxParentalRating = 7 (blocks TV-MA=9) AND BlockUnratedItems = ["Movie"].
        let kid_policy = json!({
            "IsAdministrator": false,
            "IsDisabled": false,
            "EnableAllFolders": true,
            "EnableAllDevices": true,
            "MaxParentalRating": 7,
            "BlockUnratedItems": ["Movie"],
        });
        let kid_id = users::insert(&pool, "kid", "", &kid_policy, &json!({}))
            .await
            .unwrap();
        let kid_token = app.authenticate_token("kid", "dev-kid").await;

        // Create playlist and resume progress on the unrated movie for kid.
        let playlist_id = playlists::insert_with_items(
            &pool,
            "Kid List",
            kid_id,
            Some("Video"),
            &[rated_movie_id, unrated_movie_id],
        )
        .await
        .unwrap()
        .0;
        playstate::record_playback_progress(
            &pool,
            kid_id,
            unrated_movie_id,
            10_000_000,
            Some(100_000_000),
            None,
            Utc::now(),
        )
        .await
        .unwrap();

        // /Items must hide both the TV-MA inherited episode AND the unrated movie,
        // while keeping the PG rated movie and unrated series visible.
        let items_json: Value = app
            .get_auth(
                &format!(
                    "/Users/{kid_id}/Items?Recursive=true&IncludeItemTypes=Movie,Series,Episode"
                ),
                &kid_token,
            )
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let visible_ids: Vec<String> = items_json["Items"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|v| v["Id"].as_str().map(str::to_owned))
            .collect();
        assert!(visible_ids.contains(&rated_movie_id.to_string()));
        assert!(visible_ids.contains(&unrated_series_id.to_string()));
        assert!(!visible_ids.contains(&unrated_movie_id.to_string()));
        assert!(!visible_ids.contains(&ma_ep_id.to_string()));

        // Direct detail & image endpoints must also reject both blocked items.
        for blocked in [unrated_movie_id, ma_ep_id] {
            let detail = app
                .get_auth(&format!("/Users/{kid_id}/Items/{blocked}"), &kid_token)
                .send()
                .await
                .unwrap();
            assert_eq!(detail.status(), 404, "blocked detail {blocked}");
        }
        let img = app
            .get_auth(
                &format!("/Items/{unrated_movie_id}/Images/Primary"),
                &kid_token,
            )
            .send()
            .await
            .unwrap();
        assert_eq!(img.status(), 404);

        // Resume, Playlist items, and Genres must also respect BlockUnratedItems.
        let resume: Value = app
            .get_auth(&format!("/Users/{kid_id}/Items/Resume"), &kid_token)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(resume["TotalRecordCount"], 0);

        let pl_items: Value = app
            .get_auth(
                &format!("/Playlists/{playlist_id}/Items?UserId={kid_id}"),
                &kid_token,
            )
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(pl_items["TotalRecordCount"], 1);
        assert_eq!(
            pl_items["Items"][0]["Id"].as_str(),
            Some(rated_movie_id.to_string().as_str())
        );

        let genres: Value = app
            .get_auth(&format!("/Genres?UserId={kid_id}"), &kid_token)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let genre_names: Vec<&str> = genres["Items"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|v| v["Name"].as_str())
            .collect();
        assert!(genre_names.contains(&"Family"));
        assert!(!genre_names.contains(&"IndieOnly"));

        // 3. Fail-Closed policy updates reject malformed / explicit null / blank tag fields with 400.
        for bad_policy in [
            json!({ "MaxParentalRating": "not-a-number" }),
            json!({ "BlockedTags": "single-string" }),
            json!({ "BlockedTags": null }),
            json!({ "BlockedTags": ["   "] }),
            json!({ "EnableAllFolders": null }),
            json!({ "IsAdministrator": null }),
            json!({ "BlockUnratedItems": ["NotARealCategory"] }),
        ] {
            let resp = app
                .post_auth(&format!("/Users/{kid_id}/Policy"), &admin_token)
                .json(&bad_policy)
                .send()
                .await
                .unwrap();
            assert_eq!(
                resp.status(),
                400,
                "malformed policy accepted: {bad_policy}"
            );
        }

        // Standard Emby extra keys in persisted policy remain compatible on read.
        sqlx::query(
            "UPDATE users
                SET policy = policy || '{\"BlockedFolders\": [], \"PasswordResetProviderId\": \"\", \"MaxActiveSessions\": 0}'::jsonb
              WHERE id = $1",
        )
        .bind(kid_id)
        .execute(&pool)
        .await
        .unwrap();
        app.state.authorization.invalidate_user(kid_id);
        let compat_resp = app
            .get_auth(&format!("/Users/{kid_id}/Items?Recursive=true"), &kid_token)
            .send()
            .await
            .unwrap();
        assert!(
            compat_resp.status().is_success(),
            "standard Emby extra policy keys must remain readable, got {}",
            compat_resp.status()
        );

        // 3b. External chart virtual missing items enforce BlockUnratedItems & never
        //     re-expose locally matched items excluded by VisibilityPolicy.
        let mut ma_movie = empty_media_insert("Mature Chart Movie".into(), "Movie", movie_lib);
        ma_movie.path = Some("/movies/mature_chart.mkv".into());
        ma_movie.official_rating = Some("TV-MA".into());
        ma_movie.provider_ids = json!({ "Tmdb": "888102" });
        let _ma_movie_id = items::insert(&pool, &ma_movie).await.unwrap();

        let chart_lib: i64 = sqlx::query_scalar(
            "INSERT INTO libraries (name, type, kind, paths)
             VALUES ('Chart Lib', 'movies', 'external', '[]'::jsonb) RETURNING id",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let ext_list_id: i64 = sqlx::query_scalar(
            "INSERT INTO external_lists (
                 name, provider, source_url, source_list_id, output_mode,
                 target_library_id, show_missing_items, collection_type, source_scope
             )
             VALUES (
                 'Policy Chart', 'tmdb_list', 'https://example.invalid/chart/policy', 'policy-1',
                 'virtual_library', $1, TRUE, 'movies', 'all_visible'
             ) RETURNING id",
        )
        .bind(chart_lib)
        .fetch_one(&pool)
        .await
        .unwrap();
        let missing_virtual_id: i64 = sqlx::query_scalar(
            "INSERT INTO external_list_items (list_id, position, media_type, title, tmdb_id, poster_url)
             VALUES ($1, 1, 'Movie', 'Truly Missing Movie', '888101', 'https://image.tmdb.org/t/p/w500/missing.jpg')
             RETURNING id",
        )
        .bind(ext_list_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        let hidden_local_virtual_id: i64 = sqlx::query_scalar(
            "INSERT INTO external_list_items (list_id, position, media_type, title, tmdb_id, poster_url)
             VALUES ($1, 2, 'Movie', 'Mature Chart Movie', '888102', 'https://image.tmdb.org/t/p/w500/mature.jpg')
             RETURNING id",
        )
        .bind(ext_list_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        app.state.authorization.invalidate_all();

        // Kid has BlockUnratedItems=["Movie"] AND MaxParentalRating=7 -> neither chart item is visible.
        let kid_chart: Value = app
            .get_auth(
                &format!("/Users/{kid_id}/Items?ParentId={chart_lib}"),
                &kid_token,
            )
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(kid_chart["TotalRecordCount"], 0);
        for blocked_vid in [missing_virtual_id, hidden_local_virtual_id] {
            assert_eq!(
                app.get_auth(&format!("/Users/{kid_id}/Items/{blocked_vid}"), &kid_token)
                    .send()
                    .await
                    .unwrap()
                    .status(),
                404
            );
            assert_eq!(
                app.get_auth(
                    &format!("/Items/{blocked_vid}/Images/Primary"),
                    &kid_token
                )
                .send()
                .await
                .unwrap()
                .status(),
                404
            );
        }

        // User with MaxParentalRating=7 only (no BlockUnratedItems): sees truly missing
        // virtual entry, but NEVER sees the locally hidden TV-MA movie as a virtual item.
        let rated_only_id = users::insert(
            &pool,
            "rated_only_chart_user",
            "",
            &json!({
                "EnableAllFolders": true,
                "EnableAllDevices": true,
                "MaxParentalRating": 7,
            }),
            &json!({}),
        )
        .await
        .unwrap();
        let rated_only_token = app
            .authenticate_token("rated_only_chart_user", "dev-rated-chart")
            .await;
        let rated_chart: Value = app
            .get_auth(
                &format!("/Users/{rated_only_id}/Items?ParentId={chart_lib}"),
                &rated_only_token,
            )
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(rated_chart["TotalRecordCount"], 1);
        assert_eq!(
            rated_chart["Items"][0]["Id"].as_str(),
            Some(missing_virtual_id.to_string().as_str())
        );
        assert_eq!(
            app.get_auth(
                &format!("/Users/{rated_only_id}/Items/{missing_virtual_id}"),
                &rated_only_token,
            )
            .send()
            .await
            .unwrap()
            .status(),
            200
        );
        assert_eq!(
            app.get_auth(
                &format!("/Users/{rated_only_id}/Items/{hidden_local_virtual_id}"),
                &rated_only_token,
            )
            .send()
            .await
            .unwrap()
            .status(),
            404
        );

        // 4. Corrupt persisted policy JSON in DB must fail closed (never silently allow).
        let corrupt_id = users::insert(
            &pool,
            "corrupt_policy_user",
            "",
            &json!({ "EnableAllFolders": true, "EnableAllDevices": true }),
            &json!({}),
        )
        .await
        .unwrap();
        let corrupt_token = app
            .authenticate_token("corrupt_policy_user", "dev-corrupt")
            .await;
        sqlx::query("UPDATE users SET policy = $1 WHERE id = $2")
            .bind(json!({ "EnableAllFolders": true, "BlockedTags": "corrupt-not-array" }))
            .bind(corrupt_id)
            .execute(&pool)
            .await
            .unwrap();
        app.state.authorization.invalidate_all();
        let resp = app
            .get_auth(
                &format!("/Users/{corrupt_id}/Items?Recursive=true"),
                &corrupt_token,
            )
            .send()
            .await
            .unwrap();
        assert!(
            resp.status().is_server_error() || resp.status().is_client_error(),
            "corrupt policy must fail closed, got status {}",
            resp.status()
        );
    })
    .await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn p0_p1_latest_next_up_virtual_resume_and_playlist_visibility() {
    with_isolated_app(|app, pool| async move {
        let (admin_id, admin_token, _) = app.create_and_login_user(&pool, "admin", true).await;
        let movie_lib = insert_test_library(&pool, "Movies", "movies").await;
        let tv_lib = insert_test_library(&pool, "TV", "tvshows").await;
        let base_time = Utc::now() - Duration::hours(10);

        // --- P0-3 + P1-3: Latest visibility, versionless episode, empty series, versionless season ---
        let (show_a, eps_a) = insert_test_series_and_episodes(
            &pool,
            tv_lib,
            "Show A",
            920001,
            100_000_000,
            &[(1, 1, "Ep 1")],
        )
        .await;
        let (show_b, eps_b) = insert_test_series_and_episodes(
            &pool,
            tv_lib,
            "Show B",
            920002,
            60_000_000_000,
            &[(1, 1, "Ep 1")],
        )
        .await;
        let mut empty_show_insert = empty_media_insert("Empty New Show".into(), "Series", tv_lib);
        empty_show_insert.is_folder = true;
        empty_show_insert.is_synthetic = true;
        empty_show_insert.date_created = base_time + Duration::hours(5);
        let empty_show = items::insert(&pool, &empty_show_insert).await.unwrap();

        // Set explicit timestamps:
        // Show A ep1 = base + 1h, Show A ep2 (TAG BLOCKED) = base + 8h
        // Show B ep1 = base + 3h
        // Empty New Show own date_created = base + 5h
        sqlx::query(
            "UPDATE media_entities SET date_created = $1
             WHERE id = (SELECT entity_id FROM media_versions WHERE id = $2)",
        )
        .bind(base_time)
        .bind(show_a)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE media_entities SET date_created = $1
             WHERE id = (SELECT entity_id FROM media_versions WHERE id = $2)",
        )
        .bind(base_time + Duration::hours(1))
        .bind(eps_a[0])
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE media_entities SET date_created = $1
             WHERE id = (SELECT entity_id FROM media_versions WHERE id = $2)",
        )
        .bind(base_time + Duration::hours(3))
        .bind(eps_b[0])
        .execute(&pool)
        .await
        .unwrap();

        let mut blocked_ep = empty_media_insert("Show A S01E02".into(), "Episode", tv_lib);
        blocked_ep.parent_id = Some(show_a);
        blocked_ep.series_id = Some(show_a);
        blocked_ep.parent_index_number = Some(1);
        blocked_ep.index_number = Some(2);
        blocked_ep.path = Some("/tv/show_a/s01e02.mkv".into());
        blocked_ep.date_created = base_time + Duration::hours(8);
        blocked_ep.tags = json!(["HiddenTag"]);
        let _blocked_ep_id = items::insert(&pool, &blocked_ep).await.unwrap();

        // Unrestricted single-library Latest (hits bounded reverse scan):
        // Show A (ep2 at +8h) > Empty New Show (own +5h) > Show B (ep1 at +3h).
        let admin_latest: Value = app
            .get_auth(
                &format!("/Users/{admin_id}/Items/Latest?ParentId={tv_lib}&GroupItems=true&Limit=10"),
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
        let admin_order: Vec<&str> = admin_latest
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|v| v["Id"].as_str())
            .collect();
        assert_eq!(
            admin_order,
            vec![
                show_a.to_string(),
                empty_show.to_string(),
                show_b.to_string()
            ],
            "unrestricted bounded reverse scan must rank Show A (+8h) > Empty New Show (+5h) > Show B (+3h)"
        );

        // Restricted user blocking "HiddenTag": Show A's +8h episode is hidden,
        // so Latest must rank Empty New Show (+5h) > Show B (+3h) > Show A (+1h).
        let viewer_id = users::insert(
            &pool,
            "tag_viewer",
            "",
            &json!({
                "EnableAllFolders": true,
                "EnableAllDevices": true,
                "BlockedTags": ["HiddenTag"],
                "IsTagBlockingModeInclusive": false,
            }),
            &json!({}),
        )
        .await
        .unwrap();
        let viewer_token = app.authenticate_token("tag_viewer", "dev-tag").await;
        let viewer_latest: Value = app
            .get_auth(
                &format!("/Users/{viewer_id}/Items/Latest?ParentId={tv_lib}&GroupItems=true&Limit=10"),
                &viewer_token,
            )
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let viewer_order: Vec<&str> = viewer_latest
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|v| v["Id"].as_str())
            .collect();
        assert_eq!(
            viewer_order,
            vec![
                empty_show.to_string(),
                show_b.to_string(),
                show_a.to_string()
            ],
            "hidden episode must not promote Show A in Latest"
        );

        // Single-series grouped Latest shortcut works cleanly.
        let single_latest: Value = app
            .get_auth(
                &format!("/Users/{admin_id}/Items/Latest?ParentId={show_b}&GroupItems=true"),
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
        assert_eq!(single_latest.as_array().unwrap().len(), 1);
        assert_eq!(
            single_latest[0]["Id"].as_str(),
            Some(show_b.to_string().as_str())
        );

        // --- P0-4: NextUp with unknown season (parent_index_number IS NULL) vs Season 0 special ---
        let mut null_show_insert = empty_media_insert("Unknown Season Show".into(), "Series", tv_lib);
        null_show_insert.is_folder = true;
        null_show_insert.is_synthetic = true;
        let null_show = items::insert(&pool, &null_show_insert).await.unwrap();

        let mut null_eps = Vec::new();
        for n in 1..=3 {
            let mut ep = empty_media_insert(format!("Ep {n}"), "Episode", tv_lib);
            ep.parent_id = Some(null_show);
            ep.series_id = Some(null_show);
            ep.index_number = Some(n);
            ep.parent_index_number = None; // unknown season!
            ep.path = Some(format!("/tv/unknown_season/ep{n}.mkv"));
            null_eps.push(items::insert(&pool, &ep).await.unwrap());
        }
        // Season 0 special must stay excluded from NextUp.
        let mut special_season = empty_media_insert("Specials".into(), "Season", tv_lib);
        special_season.is_folder = true;
        special_season.is_synthetic = true;
        special_season.parent_id = Some(null_show);
        special_season.series_id = Some(null_show);
        special_season.index_number = Some(0);
        let special_season_id = items::insert(&pool, &special_season).await.unwrap();
        let mut special_ep = empty_media_insert("OVA Special".into(), "Episode", tv_lib);
        special_ep.parent_id = Some(special_season_id);
        special_ep.series_id = Some(null_show);
        special_ep.season_id = Some(special_season_id);
        special_ep.parent_index_number = Some(0);
        special_ep.index_number = Some(1);
        special_ep.path = Some("/tv/unknown_season/s00e01.mkv".into());
        let special_ep_id = items::insert(&pool, &special_ep).await.unwrap();

        playstate::mark_played(&pool, admin_id, null_eps[0], Utc::now())
            .await
            .unwrap();
        playstate::mark_played(&pool, admin_id, special_ep_id, Utc::now())
            .await
            .unwrap();

        let global_next_up: Value = app
            .get_auth(&format!("/Shows/NextUp?UserId={admin_id}"), &admin_token)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let global_ids: Vec<&str> = global_next_up["Items"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|v| v["Id"].as_str())
            .collect();
        assert_eq!(global_ids, vec![null_eps[1].to_string()]);

        let series_next_up: Value = app
            .get_auth(
                &format!("/Shows/NextUp?UserId={admin_id}&SeriesId={null_show}"),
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
        let series_ids: Vec<&str> = series_next_up["Items"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|v| v["Id"].as_str())
            .collect();
        assert_eq!(
            series_ids,
            vec![null_eps[1].to_string(), null_eps[2].to_string()]
        );

        // --- P1-4: Virtual Library Resume (Movies + Series -> Episodes + Empty scope) ---
        let mut scifi_movie = empty_media_insert("SciFi Match".into(), "Movie", movie_lib);
        scifi_movie.path = Some("/movies/scifi.mkv".into());
        scifi_movie.genres = json!(["Sci-Fi"]);
        scifi_movie.run_time_ticks = Some(60_000_000_000);
        let scifi_movie_id = items::insert(&pool, &scifi_movie).await.unwrap();

        let mut other_movie = empty_media_insert("Comedy Other".into(), "Movie", movie_lib);
        other_movie.path = Some("/movies/comedy.mkv".into());
        other_movie.genres = json!(["Comedy"]);
        other_movie.run_time_ticks = Some(60_000_000_000);
        let other_movie_id = items::insert(&pool, &other_movie).await.unwrap();

        sqlx::query(
            "UPDATE media_entities SET genres = '[\"Sci-Fi\"]'::jsonb
             WHERE id = (SELECT entity_id FROM media_versions WHERE id = $1)",
        )
        .bind(show_b)
        .execute(&pool)
        .await
        .unwrap();

        let vlib_resp: Value = app
            .post_auth("/Linlang/VirtualLibraries", &admin_token)
            .json(&json!({
                "Name": "Sci-Fi Smart",
                "CollectionType": "mixed",
                "Config": { "Genres": ["Sci-Fi"] }
            }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let vlib_id: i64 = vlib_resp["Id"].as_str().unwrap().parse().unwrap();

        let empty_vlib_resp: Value = app
            .post_auth("/Linlang/VirtualLibraries", &admin_token)
            .json(&json!({
                "Name": "No Match Smart",
                "CollectionType": "mixed",
                "Config": { "Genres": ["NonexistentGenre"] }
            }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let empty_vlib_id: i64 = empty_vlib_resp["Id"].as_str().unwrap().parse().unwrap();

        // Record partial resume progress on scifi_movie, other_movie, and show_b's episode!
        // Also verify P1-7 clamp: position 90B > displayed version runtime 60B (as when
        // recorded on a 200B director's cut) -> PlayedPercentage == 100, raw ticks == 90B.
        playstate::record_playback_progress(
            &pool,
            admin_id,
            scifi_movie_id,
            90_000_000_000,
            Some(200_000_000_000),
            None,
            Utc::now(),
        )
        .await
        .unwrap();
        playstate::record_playback_progress(
            &pool,
            admin_id,
            other_movie_id,
            15_000_000_000,
            Some(60_000_000_000),
            None,
            Utc::now(),
        )
        .await
        .unwrap();
        playstate::record_playback_progress(
            &pool,
            admin_id,
            eps_b[0],
            15_000_000_000,
            Some(60_000_000_000),
            None,
            Utc::now(),
        )
        .await
        .unwrap();

        let vlib_resume: Value = app
            .get_auth(
                &format!("/Users/{admin_id}/Items/Resume?ParentId={vlib_id}"),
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
        assert_eq!(vlib_resume["TotalRecordCount"], 2);
        let resume_items = vlib_resume["Items"].as_array().unwrap();
        let resume_ids: Vec<&str> = resume_items
            .iter()
            .filter_map(|v| v["Id"].as_str())
            .collect();
        assert!(resume_ids.contains(&scifi_movie_id.to_string().as_str()));
        assert!(resume_ids.contains(&eps_b[0].to_string().as_str()));
        assert!(!resume_ids.contains(&other_movie_id.to_string().as_str()));

        let scifi_dto = resume_items
            .iter()
            .find(|v| v["Id"].as_str() == Some(scifi_movie_id.to_string().as_str()))
            .unwrap();
        assert_eq!(scifi_dto["UserData"]["PlayedPercentage"], 100);
        assert_eq!(
            scifi_dto["UserData"]["PlaybackPositionTicks"],
            90_000_000_000_i64
        );

        let empty_vlib_resume: Value = app
            .get_auth(
                &format!("/Users/{admin_id}/Items/Resume?ParentId={empty_vlib_id}"),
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
        assert_eq!(empty_vlib_resume["TotalRecordCount"], 0);
        assert_eq!(empty_vlib_resume["Items"].as_array().unwrap().len(), 0);

        // --- P1-7: Playlist folder expansion filters visibility BEFORE DISTINCT ON ---
        // Create two unmerged entities in Show B Season 1 sharing the SAME content_id:
        // Copy 1 (older, tag-blocked for tag_viewer) and Copy 2 (newer, visible).
        let (ep1_entity_id, ep1_content_id): (i64, i64) = sqlx::query(
            "SELECT e.id, e.content_id FROM media_entities e
             JOIN media_versions v ON v.entity_id = e.id WHERE v.id = $1",
        )
        .bind(eps_b[0])
        .fetch_one(&pool)
        .await
        .map(|row| (row.get(0), row.get(1)))
        .unwrap();
        sqlx::query("UPDATE media_entities SET tags = '[\"HiddenTag\"]'::jsonb WHERE id = $1")
            .bind(ep1_entity_id)
            .execute(&pool)
            .await
            .unwrap();
        let mut copy2 = empty_media_insert("Show B Ep 1 Visible Copy".into(), "Episode", tv_lib);
        copy2.parent_id = Some(show_b);
        copy2.series_id = Some(show_b);
        copy2.parent_index_number = Some(1);
        copy2.index_number = Some(1);
        copy2.path = Some("/tv/show_b/copy2_s01e01.mkv".into());
        copy2.date_created = base_time + Duration::hours(9);
        let copy2_id = items::insert(&pool, &copy2).await.unwrap();
        sqlx::query(
            "UPDATE media_entities SET content_id = $1
             WHERE id = (SELECT entity_id FROM media_versions WHERE id = $2)",
        )
        .bind(ep1_content_id)
        .bind(copy2_id)
        .execute(&pool)
        .await
        .unwrap();

        let pl_resp: Value = app
            .post_auth(
                &format!("/Playlists?Name=VisibleShow&UserId={viewer_id}&Ids={show_b}"),
                &viewer_token,
            )
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let pl_id = pl_resp["Id"].as_str().unwrap();
        let pl_list: Value = app
            .get_auth(&format!("/Playlists/{pl_id}/Items?UserId={viewer_id}"), &viewer_token)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(pl_list["TotalRecordCount"], 1);
        assert_eq!(
            pl_list["Items"][0]["Id"].as_str(),
            Some(copy2_id.to_string().as_str())
        );
    })
    .await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn p1_multi_episode_single_file_grouping_missing_nextup_and_keys() {
    with_isolated_app(|app, pool| async move {
        let (admin_id, admin_token, _) = app.create_and_login_user(&pool, "admin", true).await;
        let tv_lib = insert_test_library(&pool, "TV Multi", "tvshows").await;

        let mut series = empty_media_insert("Multi Ep Show".into(), "Series", tv_lib);
        series.is_folder = true;
        series.is_synthetic = true;
        series.provider_ids = json!({ "Tmdb": "777001" });
        let series_id = items::insert(&pool, &series).await.unwrap();
        let series_entity_id: i64 =
            sqlx::query_scalar("SELECT entity_id FROM media_versions WHERE id = $1")
                .bind(series_id)
                .fetch_one(&pool)
                .await
                .unwrap();

        let mut season = empty_media_insert("Season 1".into(), "Season", tv_lib);
        season.is_folder = true;
        season.is_synthetic = true;
        season.parent_id = Some(series_id);
        season.series_id = Some(series_id);
        season.index_number = Some(1);
        let season_id = items::insert(&pool, &season).await.unwrap();

        // Insert S01E01.mkv and S01E01-E02.mkv with the same source_group:
        // they MUST stay separate entities with distinct content_ids!
        let mut single_ep = empty_media_insert("Ep 1".into(), "Episode", tv_lib);
        single_ep.parent_id = Some(season_id);
        single_ep.series_id = Some(series_id);
        single_ep.season_id = Some(season_id);
        single_ep.parent_index_number = Some(1);
        single_ep.index_number = Some(1);
        single_ep.source_group = Some("/tv/multi/Season 1".into());
        single_ep.path = Some("/tv/multi/Season 1/Show.S01E01.mkv".into());
        let (single_ver, single_entity, single_created) =
            items::insert_with_status(&pool, &single_ep).await.unwrap();
        assert!(single_created);

        let mut multi_ep = empty_media_insert("Ep 1-2".into(), "Episode", tv_lib);
        multi_ep.parent_id = Some(season_id);
        multi_ep.series_id = Some(series_id);
        multi_ep.season_id = Some(season_id);
        multi_ep.parent_index_number = Some(1);
        multi_ep.index_number = Some(1);
        multi_ep.index_number_end = Some(2);
        multi_ep.source_group = Some("/tv/multi/Season 1".into());
        multi_ep.path = Some("/tv/multi/Season 1/Show.S01E01-E02.mkv".into());
        let (multi_ver, multi_entity, multi_created) =
            items::insert_with_status(&pool, &multi_ep).await.unwrap();
        assert!(multi_created, "S01E01-E02 must not collapse into S01E01");
        assert_ne!(single_entity, multi_entity);

        let single_key: String = sqlx::query_scalar(
            "SELECT k.data_key FROM content_keys k
             JOIN media_entities e ON e.content_id = k.content_id WHERE e.id = $1",
        )
        .bind(single_entity)
        .fetch_one(&pool)
        .await
        .unwrap();
        let multi_key: String = sqlx::query_scalar(
            "SELECT k.data_key FROM content_keys k
             JOIN media_entities e ON e.content_id = k.content_id WHERE e.id = $1",
        )
        .bind(multi_entity)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(single_key, "episode:tmdb:777001:s1:e1");
        assert_eq!(multi_key, "episode:tmdb:777001:s1:e1-e2");

        // C6: Scraping/updating S01E01-E02 with E01's TMDB episode ID must NOT merge into
        // standalone S01E01 or steal its unique direct binding in media_entity_provider_ids.
        items::update_metadata(
            &pool,
            single_ver,
            &items::MediaItemUpdate {
                provider_ids: Some(json!({ "Tmdb": "ep-777001-1" })),
                overview: Some("Standalone pilot".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let multi_updated_ver = items::update_metadata(
            &pool,
            multi_ver,
            &items::MediaItemUpdate {
                provider_ids: Some(json!({ "Tmdb": "ep-777001-1" })),
                overview: Some("Combined pilot 1-2".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(multi_updated_ver, multi_ver);
        let multi_binding_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM media_entity_provider_ids WHERE entity_id = $1",
        )
        .bind(multi_entity)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            multi_binding_count, 0,
            "multi-episode entity must never claim single-episode direct provider bindings"
        );
        assert_eq!(
            items::find_scraped_episode_by_hierarchy(
                &pool,
                tv_lib,
                series_id,
                1,
                items::EpisodeSpan::new(1, None),
            )
            .await
            .unwrap()
            .map(|r| r.id),
            Some(single_ver)
        );
        assert_eq!(
            items::find_scraped_episode_by_hierarchy(
                &pool,
                tv_lib,
                series_id,
                1,
                items::EpisodeSpan::new(1, Some(2)),
            )
            .await
            .unwrap()
            .map(|r| r.id),
            Some(multi_ver)
        );

        // I6: Invalid IndexNumberEnd edits return 400 (ValidationError), and explicit null clears it.
        assert_eq!(
            app.post_auth(&format!("/Items/{multi_ver}"), &admin_token)
                .json(&json!({ "IndexNumberEnd": 1 }))
                .send()
                .await
                .unwrap()
                .status(),
            400
        );
        assert_eq!(
            app.post_auth(&format!("/Items/{series_id}"), &admin_token)
                .json(&json!({ "IndexNumberEnd": 2 }))
                .send()
                .await
                .unwrap()
                .status(),
            400
        );
        assert!(
            app.post_auth(&format!("/Items/{multi_ver}"), &admin_token)
                .json(&json!({ "IndexNumberEnd": null }))
                .send()
                .await
                .unwrap()
                .status()
                .is_success()
        );
        let cleared_end: Option<i32> =
            sqlx::query_scalar("SELECT index_number_end FROM media_entities WHERE id = $1")
                .bind(multi_entity)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(cleared_end, None);
        assert!(
            app.post_auth(&format!("/Items/{multi_ver}"), &admin_token)
                .json(&json!({ "IndexNumberEnd": 2 }))
                .send()
                .await
                .unwrap()
                .status()
                .is_success()
        );

        // Detail endpoint exposes IndexNumberEnd = 2.
        let detail: Value = app
            .get_auth(&format!("/Users/{admin_id}/Items/{multi_ver}"), &admin_token)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(detail["IndexNumber"], 1);
        assert_eq!(detail["IndexNumberEnd"], 2);

        // Missing episodes: remove single_ver so ONLY S01E01-E02 exists locally.
        // Remote catalog has E1, E2, E3 (all aired). Only E3 must be missing!
        items::delete(&pool, single_ver).await.unwrap();
        let past = Utc::now() - Duration::days(3);
        for ep_num in 1..=3 {
            sqlx::query(
                "INSERT INTO remote_episode_catalog (series_entity_id, provider, season_number, episode_number, name, premiere_date)
                 VALUES ($1, 'tmdb', 1, $2, $3, $4)",
            )
            .bind(series_entity_id)
            .bind(ep_num)
            .bind(format!("Remote E{ep_num}"))
            .bind(past)
            .execute(&pool)
            .await
            .unwrap();
        }
        let missing = episode_catalog::virtual_episode_page_scoped(
            &pool,
            &[tv_lib],
            None,
            Default::default(),
            episode_catalog::VirtualEpisodeQuery {
                series_id: Some(series_id),
                kind: episode_catalog::VirtualEpisodeKind::Missing,
                start_index: 0,
                limit: Some(10),
                include_total: true,
                primary_image: false,
                thumb_image: false,
            },
        )
        .await
        .unwrap();
        assert_eq!(missing.total_count, 1);
        assert_eq!(missing.items[0].episode_number, 3);

        // NextUp: add local E2 (duplicate coverage) and E3. Marking S01E01-E02 played
        // must advance directly to E3 (skipping E2 because index_number_end = 2).
        let mut ep2 = empty_media_insert("Ep 2".into(), "Episode", tv_lib);
        ep2.parent_id = Some(season_id);
        ep2.series_id = Some(series_id);
        ep2.season_id = Some(season_id);
        ep2.parent_index_number = Some(1);
        ep2.index_number = Some(2);
        ep2.path = Some("/tv/multi/Season 1/Show.S01E02.mkv".into());
        let _ep2_ver = items::insert(&pool, &ep2).await.unwrap();

        let mut ep3 = empty_media_insert("Ep 3".into(), "Episode", tv_lib);
        ep3.parent_id = Some(season_id);
        ep3.series_id = Some(series_id);
        ep3.season_id = Some(season_id);
        ep3.parent_index_number = Some(1);
        ep3.index_number = Some(3);
        ep3.path = Some("/tv/multi/Season 1/Show.S01E03.mkv".into());
        let ep3_ver = items::insert(&pool, &ep3).await.unwrap();

        playstate::mark_played(&pool, admin_id, multi_ver, Utc::now())
            .await
            .unwrap();
        let next_up: Value = app
            .get_auth(
                &format!("/Shows/NextUp?UserId={admin_id}&SeriesId={series_id}"),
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
        assert_eq!(next_up["TotalRecordCount"], 1);
        assert_eq!(
            next_up["Items"][0]["Id"].as_str(),
            Some(ep3_ver.to_string().as_str())
        );

        // I10: Overlapping multi-episode file covering an unwatched episode qualifies in NextUp:
        // Watching S01E03 leaves S01E03-E04 (overlapping) and S01E05 (standalone).
        // First without standalone S01E04, S01E03-E04 must beat S01E05; then with standalone
        // S01E04 added, standalone S01E04 must beat overlapping S01E03-E04.
        let mut ep3_4 = empty_media_insert("Ep 3-4".into(), "Episode", tv_lib);
        ep3_4.parent_id = Some(season_id);
        ep3_4.series_id = Some(series_id);
        ep3_4.season_id = Some(season_id);
        ep3_4.parent_index_number = Some(1);
        ep3_4.index_number = Some(3);
        ep3_4.index_number_end = Some(4);
        ep3_4.path = Some("/tv/multi/Season 1/Show.S01E03-E04.mkv".into());
        let ep3_4_ver = items::insert(&pool, &ep3_4).await.unwrap();

        let mut ep5 = empty_media_insert("Ep 5".into(), "Episode", tv_lib);
        ep5.parent_id = Some(season_id);
        ep5.series_id = Some(series_id);
        ep5.season_id = Some(season_id);
        ep5.parent_index_number = Some(1);
        ep5.index_number = Some(5);
        ep5.path = Some("/tv/multi/Season 1/Show.S01E05.mkv".into());
        let _ep5_ver = items::insert(&pool, &ep5).await.unwrap();

        playstate::mark_played(&pool, admin_id, ep3_ver, Utc::now() + Duration::seconds(1))
            .await
            .unwrap();
        let overlap_next_up: Value = app
            .get_auth(
                &format!("/Shows/NextUp?UserId={admin_id}&SeriesId={series_id}"),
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
            overlap_next_up["Items"][0]["Id"].as_str(),
            Some(ep3_4_ver.to_string().as_str()),
            "overlapping S01E03-E04 covering unwatched E4 must beat S01E05"
        );

        let mut ep4 = empty_media_insert("Ep 4".into(), "Episode", tv_lib);
        ep4.parent_id = Some(season_id);
        ep4.series_id = Some(series_id);
        ep4.season_id = Some(season_id);
        ep4.parent_index_number = Some(1);
        ep4.index_number = Some(4);
        ep4.path = Some("/tv/multi/Season 1/Show.S01E04.mkv".into());
        let ep4_ver = items::insert(&pool, &ep4).await.unwrap();

        let standalone_wins: Value = app
            .get_auth(
                &format!("/Shows/NextUp?UserId={admin_id}&SeriesId={series_id}"),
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
            standalone_wins["Items"][0]["Id"].as_str(),
            Some(ep4_ver.to_string().as_str()),
            "standalone S01E04 must beat overlapping S01E03-E04"
        );
    })
    .await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn p1_seven_table_public_ids_and_provider_names() {
    with_isolated_app(|app, pool| async move {
        let (_admin_id, admin_token, _) = app.create_and_login_user(&pool, "id_admin", true).await;
        let user_id = users::insert(&pool, "id_owner", "", &json!({}), &json!({}))
            .await
            .unwrap();
        let lib_id = insert_test_library(&pool, "IDs Lib", "movies").await;
        let mut movie = empty_media_insert("ID Movie".into(), "Movie", lib_id);
        movie.path = Some("/movies/id_movie.mkv".into());
        let ver_id = items::insert(&pool, &movie).await.unwrap();
        let pl_id = playlists::insert(&pool, "ID PL", user_id, None)
            .await
            .unwrap();
        let col_id = collections::insert(&pool, "ID Col", Some(user_id), false)
            .await
            .unwrap();
        let person_id: i64 = sqlx::query_scalar(
            "INSERT INTO people (identity_key, name) VALUES ('id-person-1', 'ID Person') RETURNING id",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let genre_id: i64 = sqlx::query_scalar(
            "INSERT INTO taxonomy_items (item_type, name) VALUES ('Genre', 'IDGenre') RETURNING id",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let ext_list_id: i64 = sqlx::query_scalar(
            "INSERT INTO external_lists (name, provider, source_url, source_list_id, output_mode)
             VALUES ('Chart', 'tmdb_list', 'https://example.invalid/list/1', '1', 'virtual_library') RETURNING id",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let ext_item_id: i64 = sqlx::query_scalar(
            "INSERT INTO external_list_items (list_id, position, media_type, title)
             VALUES ($1, 1, 'Movie', 'Virtual Chart Movie') RETURNING id",
        )
        .bind(ext_list_id)
        .fetch_one(&pool)
        .await
        .unwrap();

        // All 7 public-ID tables resolve accurately.
        for (id, expected) in [
            (ver_id, MediaResourceKind::MediaVersion),
            (lib_id, MediaResourceKind::Library),
            (pl_id, MediaResourceKind::Playlist),
            (col_id, MediaResourceKind::Collection),
            (person_id, MediaResourceKind::Person),
            (genre_id, MediaResourceKind::Genre),
            (ext_item_id, MediaResourceKind::ExternalListItem),
        ] {
            assert_eq!(
                resource_ids::resolve_resource_kind(&pool, id).await.unwrap(),
                Some(expected)
            );
        }

        // Healthy DB passes the 7-table integrity audit.
        let audit = resource_ids::audit_public_resource_ids(&pool)
            .await
            .unwrap();
        assert!(audit.is_clean(), "unexpected audit failure: {audit:?}");
        resource_ids::verify_public_resource_ids_integrity(&pool)
            .await
            .unwrap();

        // CHECK (id >= 10) rejects reserved virtual root IDs across all 7 tables.
        let reserved_err = sqlx::query(
            "INSERT INTO external_list_items (id, list_id, position, media_type, title)
             VALUES (5, $1, 2, 'Movie', 'Reserved ID')",
        )
        .bind(ext_list_id)
        .execute(&pool)
        .await
        .unwrap_err();
        assert_eq!(
            reserved_err
                .as_database_error()
                .and_then(|e| e.code())
                .as_deref(),
            Some("23514")
        );

        // Provider casing function preserves TmdbEg and Zap2It.
        for (input, expected) in [
            ("tmdb", "Tmdb"),
            ("imdb", "Imdb"),
            ("tmdbeg", "TmdbEg"),
            ("zap2it", "Zap2It"),
            ("bangumi", "Bangumi"),
        ] {
            let rendered: String = sqlx::query_scalar("SELECT public.emby_provider_name($1)")
                .bind(input)
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(rendered, expected, "provider {input}");
        }

        // Cross-table duplicate ID causes resolve_resource_kind (LIMIT 2) and audit to fail closed.
        sqlx::query(
            "INSERT INTO taxonomy_items (id, item_type, name) VALUES ($1, 'Genre', 'DupID')",
        )
        .bind(ext_item_id)
        .execute(&pool)
        .await
        .unwrap();
        let conflict = resource_ids::resolve_resource_kind(&pool, ext_item_id)
            .await
            .unwrap_err();
        assert!(
            matches!(conflict, emby_db::DbError::Conflict(_)),
            "expected Conflict for duplicate public ID, got {conflict:?}"
        );
        assert!(
            resource_ids::verify_public_resource_ids_integrity(&pool)
                .await
                .is_err()
        );

        // C8: Destructive delete preview & execution bypass cached resource-kind hints
        // and fail closed with 409 Conflict on cross-table public ID ambiguity.
        app.state
            .media_cache
            .cache_media_resource_kind(ext_item_id, MediaResourceKind::ExternalListItem);
        assert_eq!(
            app.get_auth(&format!("/Items/{ext_item_id}/DeleteInfo"), &admin_token)
                .send()
                .await
                .unwrap()
                .status(),
            409
        );
        assert_eq!(
            app.delete_auth(&format!("/Items/{ext_item_id}"), &admin_token)
                .send()
                .await
                .unwrap()
                .status(),
            409
        );
    })
    .await;
}
