//! PostgreSQL 19 integration tests for the Library & Collection Cover Generator:
//! config listing, live preview & apply across physical libraries, virtual
//! libraries, and BoxSet collections, batch generation with manual-cover
//! protection & exclusion enforcement, admin-only access control, and custom
//! font upload validation.

#[path = "fixtures/cover_font.rs"]
mod cover_font;

use reqwest::header::{CACHE_CONTROL, CONTENT_TYPE, ETAG};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::common::{TestApp, empty_media_insert, insert_test_library, test_pool};

// Valid 200x300 1-bit PNGs (distinct hashes/tags for movie poster & manual cover).
const MOVIE_POSTER_PNG_B64: &str = "iVBORw0KGgoAAAANSUhEUgAAAMgAAAEsAQAAAACugcETAAAAHklEQVR42u3BMQEAAADCoPVPbQdvoAAAAAAAAADgNx54AAG94zQeAAAAAElFTkSuQmCC";
const MANUAL_COVER_PNG_B64: &str = "iVBORw0KGgoAAAANSUhEUgAAAMoAAAEvAQAAAAAs4GOAAAAAH0lEQVR42u3BAQ0AAADCoPdPbQ43oAAAAAAAAACASwMf9QABsWZ/BwAAAABJRU5ErkJggg==";

fn find_target<'a>(config_body: &'a Value, target_key: &str) -> &'a Value {
    config_body["Targets"]
        .as_array()
        .expect("Targets array in cover generator config")
        .iter()
        .find(|entry| entry["TargetKey"].as_str() == Some(target_key))
        .unwrap_or_else(|| panic!("expected target '{target_key}' in config: {config_body}"))
}

fn find_batch_item<'a>(batch_body: &'a Value, target_key: &str) -> &'a Value {
    batch_body["Results"]
        .as_array()
        .expect("Results array in batch response")
        .iter()
        .find(|entry| entry["TargetKey"].as_str() == Some(target_key))
        .unwrap_or_else(|| panic!("expected batch result for '{target_key}': {batch_body}"))
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn cover_generator_config_preview_and_generate_for_physical_virtual_and_collection() {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = &Uuid::new_v4().simple().to_string()[..8];

    let (admin_id, admin_token, _) = app
        .create_and_login_user(&pool, &format!("cg_admin_{suffix}"), true)
        .await;

    // 1. Seed physical library + movie with local Primary poster, virtual library, and BoxSet collection.
    let phys_lib = insert_test_library(&pool, &format!("华语电影_{suffix}"), "movies").await;
    let mut movie = empty_media_insert(format!("CoverFilm_{suffix}"), "Movie", phys_lib);
    movie.path = Some(format!("/media/cg_{suffix}/film.mkv"));
    movie.production_year = Some(2024);
    movie.community_rating = Some(8.9);
    movie.genres = json!(["Drama"]);
    let movie_id = emby_db::repo::items::insert(&pool, &movie).await.unwrap();

    let upload_poster = app
        .post_auth(&format!("/Items/{movie_id}/Images/Primary"), &admin_token)
        .body(MOVIE_POSTER_PNG_B64)
        .send()
        .await
        .unwrap();
    assert_eq!(upload_poster.status(), 204);

    let candidates = emby_db::repo::items::cover_candidates(&pool, &[movie_id])
        .await
        .unwrap();
    assert_eq!(candidates.len(), 1);
    let entity_id = candidates[0].entity_id;
    assert!(candidates[0].has_artwork);
    let query = emby_db::repo::items::ItemQuery {
        library_id: Some(phys_lib),
        item_types: Some(vec!["Movie".into(), "Series".into()]),
        limit: Some(1),
        collapse_media_versions: true,
        ..Default::default()
    };
    assert_eq!(
        emby_db::repo::items::query_cover_artwork(&pool, &query)
            .await
            .unwrap(),
        [(entity_id, true)]
    );
    let excluded = emby_db::repo::items::ItemQuery {
        exclude_ids: Some(vec![movie_id]),
        ..query
    };
    assert!(
        emby_db::repo::items::query_cover_artwork(&pool, &excluded)
            .await
            .unwrap()
            .is_empty()
    );
    let paths = emby_db::repo::images::get_entity_artwork_paths(&pool, &[entity_id, entity_id, -1])
        .await
        .unwrap();
    let (poster_path, _) = emby_db::repo::images::get_owner_image_path_and_tag(
        &pool, "Entity", entity_id, "Primary", 0,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(paths.len(), 1);
    assert_eq!(paths.get(&(entity_id, false)), Some(&poster_path));

    let vlib_resp = app
        .post_auth("/Linlang/VirtualLibraries", &admin_token)
        .json(&json!({
            "Name": format!("高分佳作_{suffix}"),
            "CollectionType": "movies",
            "Config": {
                "SourceLibraryIds": [phys_lib.to_string()],
                "MinCommunityRating": 8.0
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(vlib_resp.status(), 200);
    let vlib_body: Value = vlib_resp.json().await.unwrap();
    let vlib_id = vlib_body["Id"].as_str().unwrap().parse::<i64>().unwrap();

    let col_id = emby_db::repo::collections::insert_with_items(
        &pool,
        &format!("诺兰合集_{suffix}"),
        None,
        &[movie_id],
        false,
    )
    .await
    .unwrap();

    let phys_key = format!("library:{phys_lib}");
    let vlib_key = format!("library:{vlib_id}");
    let col_key = format!("collection:{col_id}");

    // 2. GET /Linlang/CoverGenerator/Config enumerates all 3 targets with correct default aspect ratios.
    let cfg_resp = app
        .get_auth("/Linlang/CoverGenerator/Config", &admin_token)
        .send()
        .await
        .unwrap();
    assert_eq!(cfg_resp.status(), 200);
    let cfg_body: Value = cfg_resp.json().await.unwrap();
    assert_eq!(cfg_body["DefaultFontScale"], "standard");
    let builtin_fonts: Vec<&Value> = cfg_body["Fonts"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|f| f["IsCustom"] == false)
        .collect();
    assert_eq!(
        builtin_fonts.len(),
        11,
        "expected 11 built-in SIL OFL fonts"
    );
    assert_eq!(
        builtin_fonts
            .iter()
            .filter(|f| f["IsLatinOnly"] == false)
            .count(),
        7,
        "expected 7 built-in CJK fonts"
    );
    assert_eq!(
        builtin_fonts
            .iter()
            .filter(|f| f["IsLatinOnly"] == true)
            .count(),
        4,
        "expected 4 built-in Latin fonts"
    );

    let phys_target = find_target(&cfg_body, &phys_key);
    assert_eq!(phys_target["Kind"], "library");
    assert_eq!(phys_target["IsVirtual"], false);
    assert_eq!(phys_target["DefaultAspectRatio"], "landscape_16x9");
    assert_eq!(phys_target["HasPrimaryImage"], false);
    assert_eq!(phys_target["IsGeneratedCover"], false);
    assert_eq!(phys_target["HasManualCover"], false);

    let vlib_target = find_target(&cfg_body, &vlib_key);
    assert_eq!(vlib_target["Kind"], "library");
    assert_eq!(vlib_target["IsVirtual"], true);
    assert_eq!(vlib_target["DefaultAspectRatio"], "landscape_16x9");

    let col_target = find_target(&cfg_body, &col_key);
    assert_eq!(col_target["Kind"], "collection");
    assert_eq!(col_target["IsVirtual"], false);
    assert_eq!(col_target["DefaultAspectRatio"], "portrait_2x3");

    // 3. POST /Linlang/CoverGenerator/Preview renders all 4 templates across 16:9 / 2:3 and font scales.
    for (template, font_scale) in [
        ("diagonal_collage", "standard"),
        ("layered_fan", "large"),
        ("hero_backdrop", "compact"),
        ("grid_collage", "large"),
    ] {
        let lib_preview = app
            .post_auth("/Linlang/CoverGenerator/Preview", &admin_token)
            .json(&json!({
                "TargetKey": phys_key,
                "Template": template,
                "FontScale": font_scale,
                "OutputFormat": "jpeg"
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(lib_preview.status(), 200);
        assert_eq!(lib_preview.headers()[CONTENT_TYPE], "image/jpeg");
        assert_eq!(lib_preview.headers()[CACHE_CONTROL], "no-store");
        let palette = lib_preview
            .headers()
            .get("x-cover-palette")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(
            palette.starts_with('#') && palette.len() == 7,
            "palette={palette}"
        );
        let lib_preview_bytes = lib_preview.bytes().await.unwrap();
        assert_eq!(
            emby_metadata::images::read_image_dimensions_with_limits(&lib_preview_bytes).unwrap(),
            (1920, 1080)
        );

        let col_preview = app
            .post_auth("/Linlang/CoverGenerator/Preview", &admin_token)
            .json(&json!({
                "TargetKey": col_key,
                "Template": template,
                "FontScale": font_scale,
                "OutputFormat": "jpeg"
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(col_preview.status(), 200);
        assert_eq!(col_preview.headers()[CONTENT_TYPE], "image/jpeg");
        let col_preview_bytes = col_preview.bytes().await.unwrap();
        assert_eq!(
            emby_metadata::images::read_image_dimensions_with_limits(&col_preview_bytes).unwrap(),
            (1000, 1500)
        );
    }

    // 4. POST /Linlang/CoverGenerator/Generate applies covers to all 3 targets and persists FontScale.
    for (target_key, item_id, expected_dims, template, font_scale) in [
        (
            &phys_key,
            phys_lib,
            (1920_u32, 1080_u32),
            "diagonal_collage",
            "large",
        ),
        (
            &vlib_key,
            vlib_id,
            (1920_u32, 1080_u32),
            "layered_fan",
            "standard",
        ),
        (
            &col_key,
            col_id,
            (1000_u32, 1500_u32),
            "grid_collage",
            "compact",
        ),
    ] {
        let request = json!({
            "TargetKey": target_key,
            "Template": template,
            "FontScale": font_scale,
            "OutputFormat": "jpeg",
            "SaveConfig": true
        });
        let gen_resp = app
            .post_auth("/Linlang/CoverGenerator/Generate", &admin_token)
            .json(&request)
            .send()
            .await
            .unwrap();
        assert_eq!(gen_resp.status(), 200);
        let gen_body: Value = gen_resp.json().await.unwrap();
        assert_eq!(gen_body["TargetKey"].as_str(), Some(target_key.as_str()));
        assert_eq!(gen_body["Width"], expected_dims.0);
        assert_eq!(gen_body["Height"], expected_dims.1);
        let image_tag = gen_body["ImageTag"].as_str().unwrap().to_string();
        assert!(!image_tag.is_empty());
        if item_id == phys_lib {
            let cover =
                || emby_db::repo::images::get_owner_image(&pool, "Library", phys_lib, "Primary", 0);
            let original = cover().await.unwrap().unwrap();
            for repair in [false, true] {
                if repair {
                    tokio::fs::remove_file(&original.path).await.unwrap();
                }
                let repeated = app
                    .post_auth("/Linlang/CoverGenerator/Generate", &admin_token)
                    .json(&request)
                    .send()
                    .await
                    .unwrap();
                assert_eq!(repeated.status(), 200);
                let current = cover().await.unwrap().unwrap();
                assert_eq!(current.tag, image_tag);
                assert_eq!(current.id != original.id, repair);
            }
            // The missing-file observation belongs to the row before the repair.
            assert_eq!(
                emby_db::repo::images::delete_missing_file_records(
                    &pool,
                    "Library",
                    phys_lib,
                    [(original.id, original.path)]
                )
                .await
                .unwrap(),
                0
            );
        }

        // Verify standard Emby Primary image endpoint serves our generated cover.
        let served = app
            .get_auth(&format!("/Items/{item_id}/Images/Primary"), &admin_token)
            .send()
            .await
            .unwrap();
        assert_eq!(served.status(), 200);
        assert_eq!(served.headers()[CONTENT_TYPE], "image/jpeg");
        assert_eq!(served.headers()[ETAG], format!("\"{image_tag}\"").as_str());
        let served_bytes = served.bytes().await.unwrap();
        assert_eq!(
            emby_metadata::images::read_image_dimensions_with_limits(&served_bytes).unwrap(),
            expected_dims
        );
    }

    // 5. GET /Linlang/CoverGenerator/Config now reports IsGeneratedCover=true for all 3 targets.
    let cfg_after: Value = app
        .get_auth("/Linlang/CoverGenerator/Config", &admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    for key in [&phys_key, &vlib_key, &col_key] {
        let summary = find_target(&cfg_after, key);
        assert_eq!(summary["HasPrimaryImage"], true, "target={key}");
        assert_eq!(summary["IsGeneratedCover"], true, "target={key}");
        assert_eq!(summary["HasManualCover"], false, "target={key}");
        assert_eq!(
            summary["CurrentImageTag"], summary["Config"]["LastGeneratedTag"],
            "target={key}"
        );
        assert!(summary["Config"]["LastGeneratedAt"].is_string());
    }
    assert_eq!(
        find_target(&cfg_after, &phys_key)["Config"]["FontScale"],
        "large"
    );
    assert_eq!(
        find_target(&cfg_after, &col_key)["Config"]["FontScale"],
        "compact"
    );

    let _ = emby_db::repo::collections::delete(&pool, col_id).await;
    let _ = emby_db::repo::libraries::delete(&pool, vlib_id).await;
    let _ = emby_db::repo::libraries::delete(&pool, phys_lib).await;
    let _ = emby_db::repo::users::delete(&pool, admin_id).await;

    // The audience query sees all active accounts. Keep these disjoint
    // grants and deliberately corrupt policy isolated from other PG tests.
    crate::common::with_isolated_app(|app, pool| async move {
        if let Err(error) = shared_cover_safety(&app, &pool).await {
            panic!("shared cover regression failed: {error:#}");
        }
    })
    .await;
}

async fn generated_tag(app: &TestApp, token: &str, key: &str) -> anyhow::Result<String> {
    let result: Value = app
        .post_auth("/Linlang/CoverGenerator/Generate", token)
        .json(&json!({"TargetKey":key, "SaveConfig":false}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    Ok(result["ImageTag"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("missing tag"))?
        .to_owned())
}

async fn cover_movie(
    app: &TestApp,
    pool: &sqlx::PgPool,
    admin: &str,
    library: i64,
    name: &str,
) -> anyhow::Result<i64> {
    let mut movie = empty_media_insert(name.into(), "Movie", library);
    movie.provider_ids = json!({"Tmdb": "810001"});
    movie.tags = json!(["restricted"]);
    movie.community_rating = Some(8.9);
    let version = emby_db::repo::items::insert(pool, &movie).await?;
    app.post_auth(&format!("/Items/{version}/Images/Primary"), admin)
        .body(MOVIE_POSTER_PNG_B64)
        .send()
        .await?
        .error_for_status()?;
    Ok(version)
}

async fn shared_cover_safety(app: &TestApp, pool: &sqlx::PgPool) -> anyhow::Result<()> {
    use emby_app::cover_generator::{
        CoverSelectionMode, collect_target_posters, load_config, resolve_target_descriptor,
    };
    use emby_db::repo::{collections, items, users};

    let (_, admin, _) = app.create_and_login_user(pool, "cover-admin", true).await;
    let (alice, token, _) = app.create_and_login_user(pool, "cover-alice", false).await;
    let (bob, _, _) = app.create_and_login_user(pool, "cover-bob", false).await;
    let a = insert_test_library(pool, "Library A", "movies").await;
    let b = insert_test_library(pool, "Library B", "movies").await;
    // Seed B's copy first. A collection containing that canonical title
    // must select A's later copy when the owner cannot access B.
    let second = cover_movie(app, pool, &admin, b, "B").await?;
    let first = cover_movie(app, pool, &admin, a, "A").await?;
    let contents: std::collections::HashMap<i64, i64> =
        items::get_by_ids_projected(pool, &[first, second], items::MediaItemFields::BASIC)
            .await?
            .into_iter()
            .map(|row| (row.id, row.content_id))
            .collect();
    assert_eq!(contents[&first], contents[&second]);
    let entity = items::entity_id_for_version(pool, first)
        .await?
        .ok_or_else(|| anyhow::anyhow!("missing entity"))?;
    let grant = |id: i64| json!({"EnableAllFolders":false,"EnabledFolders":[id.to_string()]});
    users::update_policy(pool, alice, &grant(a)).await?;
    users::update_policy(pool, bob, &grant(b)).await?;

    let store = app.state.image_store();
    let key = format!("library:{a}");
    let endpoint = format!("/Items/{a}/Images/Primary");
    let tag = generated_tag(app, &admin, &key).await?;
    let mut unrelated = grant(b);
    unrelated["BlockUnratedItems"] = json!(["Movie"]);
    unrelated["BlockedTags"] = json!(["restricted"]);
    users::update_policy(pool, bob, &unrelated).await?;
    assert_eq!(generated_tag(app, &admin, &key).await?, tag);
    let cfg = load_config(&store).await?;
    assert_eq!(
        cfg.targets[&key].last_generated_entity_ids,
        Some(vec![entity])
    );
    assert_eq!(app.get_auth(&endpoint, &token).send().await?.status(), 200);
    assert_eq!(app.get(&endpoint).send().await?.status(), 404);

    let select = async |target: &str, pin: i64, excluded: &[i64]| {
        let descriptor = resolve_target_descriptor(&store, target).await?;
        collect_target_posters(
            &store,
            &descriptor,
            CoverSelectionMode::TopRated,
            &[pin],
            excluded,
            true,
            1,
            1,
        )
        .await
    };
    // A full pin list used to bypass candidate selection completely.
    assert!(select(&key, second, &[first]).await?.is_empty());
    let private =
        collections::insert_with_items(pool, "Owned", Some(alice), &[first, second], false).await?;
    let owned = format!("collection:{private}");
    assert_eq!(select(&owned, first, &[]).await?.len(), 1);
    let private_tag = generated_tag(app, &admin, &owned).await?;
    assert!(!private_tag.is_empty());
    assert_eq!(
        load_config(&store).await?.targets[&owned].last_generated_entity_ids,
        Some(vec![entity])
    );
    assert_eq!(
        app.get(&format!("/Items/{private}/Images/Primary"))
            .send()
            .await?
            .status(),
        404
    );
    assert!(select(&owned, second, &[first]).await?.is_empty());
    let public = collections::insert_with_items(pool, "Public", None, &[first], false).await?;
    let shared = format!("collection:{public}");
    // Bob cannot see the tagged title, so is outside the public audience.
    assert_eq!(select(&shared, first, &[]).await?.len(), 1);
    users::update_policy(pool, bob, &grant(b)).await?;
    // With two visible copies in disjoint libraries, neither entity is
    // permitted to everyone entitled to the public collection.
    assert!(select(&shared, first, &[]).await?.is_empty());

    let (system, _) = emby_db::repo::libraries::ensure_system_boxsets_library(pool).await?;
    let system = system.ok_or_else(|| anyhow::anyhow!("missing system boxsets"))?;
    assert!(
        select(&format!("library:{}", system.id), first, &[])
            .await?
            .is_empty()
    );
    let custom = insert_test_library(pool, "Curated", "boxsets").await;
    let mut custom_scope = grant(a);
    custom_scope["EnabledFolders"] = json!([a.to_string(), custom.to_string()]);
    custom_scope["BlockUnratedItems"] = json!(["Series"]);
    users::update_policy(pool, alice, &custom_scope).await?;
    // Only Alice receives this BoxSet view. A Series-only block still
    // allows its unrated Movie member.
    assert_eq!(
        select(&format!("library:{custom}"), first, &[])
            .await?
            .len(),
        1
    );
    users::update_policy(pool, alice, &grant(a)).await?;

    let virtual_target: Value = app
        .post_auth("/Linlang/VirtualLibraries", &admin)
        .json(
            &json!({"Name":"Virtual", "CollectionType":"movies", "Config":{
                "SourceLibraryIds":[a.to_string()], "MinCommunityRating":8.0
            }}),
        )
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let virtual_id = virtual_target["Id"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("missing library id"))?;
    let virtual_key = format!("library:{virtual_id}");
    assert_eq!(select(&virtual_key, first, &[]).await?.len(), 1);
    users::update_policy(pool, bob, &grant(virtual_id.parse()?)).await?;
    assert!(select(&virtual_key, first, &[]).await?.is_empty());
    users::update_policy(pool, bob, &grant(b)).await?;

    let videos = insert_test_library(pool, "Fallback", "homevideos").await;
    let video = items::insert(pool, &empty_media_insert("Home".into(), "Video", videos)).await?;
    app.post_auth(&format!("/Items/{video}/Images/Backdrop"), &admin)
        .body(MOVIE_POSTER_PNG_B64)
        .send()
        .await?
        .error_for_status()?;
    let video_key = format!("library:{videos}");
    let mut video_scope = grant(videos);
    video_scope["BlockUnratedItems"] = json!(["Movie"]);
    users::update_policy(pool, bob, &video_scope).await?;
    // An out-of-folder pin forces the actual Video fallback query.
    assert_eq!(select(&video_key, first, &[]).await?.len(), 1);
    video_scope["BlockUnratedItems"] = json!(["Other"]);
    users::update_policy(pool, bob, &video_scope).await?;
    assert!(select(&video_key, video, &[]).await?.is_empty());
    users::update_policy(pool, bob, &grant(b)).await?;

    let mut restricted = grant(a);
    restricted["BlockedTags"] = json!(["restricted"]);
    users::update_policy(pool, alice, &restricted).await?;
    assert!(select(&owned, first, &[]).await?.is_empty());
    assert!(select(&key, first, &[]).await?.is_empty());
    // Warmed validators must not turn a stale image into a 304.
    let stale = app
        .get_auth(&endpoint, &token)
        .header(reqwest::header::IF_NONE_MATCH, format!("\"{tag}\""))
        .send()
        .await?;
    assert_eq!(stale.status(), 404);
    // Single generation and an admitted background repair serialize by
    // target. Explicit generation also covers a saturated render budget.
    assert_ne!(generated_tag(app, &admin, &key).await?, tag);
    let repaired = load_config(&store).await?;
    assert_eq!(
        repaired.targets[&key].last_generated_entity_ids,
        Some(vec![])
    );
    assert_eq!(app.get(&endpoint).send().await?.status(), 200);

    // A manual replacement is independent of the old generated evidence.
    app.post_auth(&endpoint, &admin)
        .body(MANUAL_COVER_PNG_B64)
        .send()
        .await?
        .error_for_status()?;
    let manual = app
        .get_auth(&endpoint, &token)
        .send()
        .await?
        .error_for_status()?
        .bytes()
        .await?;
    assert_eq!(
        app.get(&endpoint)
            .send()
            .await?
            .error_for_status()?
            .bytes()
            .await?,
        manual
    );
    restricted["BlockUnratedItems"] = json!(["invalid-category"]);
    users::update_policy(pool, alice, &restricted).await?;
    assert!(matches!(
        select(&key, first, &[]).await,
        Err(emby_app::AppError::ValidationError(_))
    ));
    assert_eq!(select(&format!("library:{b}"), second, &[]).await?.len(), 1);
    assert_eq!(
        app.get(&endpoint)
            .send()
            .await?
            .error_for_status()?
            .bytes()
            .await?,
        manual
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn collection_cover_pages_preserve_rank_pins_and_seed() -> anyhow::Result<()> {
    use emby_app::cover_generator::{
        CoverSelectionMode, collect_target_posters, resolve_target_descriptor,
    };
    use emby_db::repo::{collections, images, items};

    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let dir = tempfile::tempdir()?;
    let library = insert_test_library(&pool, &Uuid::new_v4().to_string(), "movies").await;
    let mut versions = Vec::new();
    let start = chrono::Utc::now() - chrono::Duration::hours(1);
    for i in 0..32 {
        let mut movie = empty_media_insert(format!("Cover {i}"), "Movie", library);
        movie.date_created = start + chrono::Duration::seconds(i);
        movie.community_rating = match i {
            25 | 28..=30 => Some(10.0),
            27 => None,
            31 => Some(9.0),
            _ => Some(8.0),
        };
        versions.push(items::insert(&pool, &movie).await?);
    }
    let collection =
        collections::insert_with_items(&pool, &Uuid::new_v4().to_string(), None, &versions, false)
            .await?;
    let entities = items::entity_ids_for_versions(&pool, &versions).await?;
    let entity = |i: usize| entities[&versions[i]];
    // The reader returns bytes to the renderer. Distinct one-byte files
    // identify each slot, and missing files 1..=24 force a second page.
    for i in 0..32 {
        if i == 30 {
            continue;
        }
        let mut slots = vec![("Primary", 0, i as u8)];
        if matches!(i, 0 | 26) {
            slots.push(("Backdrop", 0, 100 + i as u8));
        } else if i == 29 {
            slots = vec![("Backdrop", 1, 129)];
        }
        for (kind, index, byte) in slots {
            let path = dir.path().join(byte.to_string());
            if !(1..=24).contains(&i) {
                tokio::fs::write(&path, [byte]).await?;
            }
            let tag = if i == 28 { "" } else { "poster" };
            images::upsert_owner_image(
                &pool,
                "Entity",
                entity(i),
                kind,
                index,
                path.to_str().unwrap(),
                tag,
                None,
                None,
                1,
                "jpg",
            )
            .await?;
        }
    }
    let excluded = [versions[25]];
    let scope = collections::PublicCollectionSampleScope::default();
    let page = collections::scoped_cover_entity_ids(
        &pool,
        collection,
        &excluded,
        collections::CoverOrder::Rating,
        0,
        3,
        &scope,
    )
    .await?;
    assert_eq!(page, [Some(entity(31)), Some(entity(0)), Some(entity(1))]);
    let pool_ids = collections::scoped_cover_entity_ids(
        &pool,
        collection,
        &excluded,
        collections::CoverOrder::Membership,
        0,
        collections::COVER_PAGE_SIZE,
        &scope,
    )
    .await?;
    assert_eq!(pool_ids.len(), 31);
    assert_eq!(pool_ids.iter().filter(|slot| slot.is_none()).count(), 2);
    let store = app.state.image_store();
    let target = resolve_target_descriptor(&store, &format!("collection:{collection}")).await?;
    // Fix the mixed seed independently of the database's generated ID.
    let seed = 43 ^ (collection as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let select = async |mode, pins: &[i64], hero| {
        collect_target_posters(&store, &target, mode, pins, &excluded, hero, seed, 4)
            .await
            .unwrap()
            .iter()
            .map(|p| p.bytes[0])
            .collect::<Vec<_>>()
    };
    // Pinned backdrop wins once. The later page must prefer 26's primary.
    assert_eq!(
        select(CoverSelectionMode::TopRated, &[versions[0]], true).await,
        [100, 31, 26, 27]
    );
    // A full set of pins with unreadable files still needs ranked candidates.
    assert_eq!(
        select(CoverSelectionMode::TopRated, &versions[..4], false).await,
        [0, 31, 26, 27]
    );
    assert_eq!(
        select(CoverSelectionMode::RecentlyAdded, &[], false).await,
        [31, 27, 26, 0]
    );
    // The untagged primary and both members without a usable slot must
    // retain their original positions in the seeded shuffle input.
    assert_eq!(
        select(CoverSelectionMode::Random, &[], false).await,
        [26, 28, 0, 31]
    );
    collections::delete(&pool, collection).await?;
    emby_db::repo::libraries::delete(&pool, library).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn cover_generator_batch_respects_manual_covers_and_exclusions() {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = &Uuid::new_v4().simple().to_string()[..8];

    let (admin_id, admin_token, _) = app
        .create_and_login_user(&pool, &format!("cg_batch_{suffix}"), true)
        .await;

    let manual_lib = insert_test_library(&pool, &format!("Manual_{suffix}"), "movies").await;
    let excluded_lib = insert_test_library(&pool, &format!("Excluded_{suffix}"), "movies").await;
    let empty_lib = insert_test_library(&pool, &format!("Empty_{suffix}"), "movies").await;
    let regen_lib = insert_test_library(&pool, &format!("Regen_{suffix}"), "movies").await;

    let manual_key = format!("library:{manual_lib}");
    let excluded_key = format!("library:{excluded_lib}");
    let empty_key = format!("library:{empty_lib}");
    let regen_key = format!("library:{regen_lib}");

    // Upload a manual cover directly via standard Emby image upload.
    let manual_upload = app
        .post_auth(&format!("/Items/{manual_lib}/Images/Primary"), &admin_token)
        .body(MANUAL_COVER_PNG_B64)
        .send()
        .await
        .unwrap();
    assert_eq!(manual_upload.status(), 204);
    let (_, manual_tag_before) = emby_db::repo::images::get_owner_image_path_and_tag(
        &pool, "Library", manual_lib, "Primary", 0,
    )
    .await
    .unwrap()
    .expect("manual cover row stored");

    // Mark excluded_lib as excluded and ensure RespectManualCovers is enabled.
    let mut targets_patch = serde_json::Map::new();
    targets_patch.insert(excluded_key.clone(), json!({ "Excluded": true }));
    let exclude_resp = app
        .post_auth("/Linlang/CoverGenerator/Config", &admin_token)
        .json(&json!({
            "RespectManualCovers": true,
            "Targets": targets_patch
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(exclude_resp.status(), 200);

    // A targeted batch should neither enumerate the catalog nor load library roots.
    // Use one fresh connection so only the batch's prepared statements are observed.
    let mut scoped = app.state.clone();
    scoped.db = crate::common::test_pool_with_size(1).await;
    let images = scoped.image_store();
    let batch = async |keys| {
        emby_app::cover_generator::generate_batch_covers(
            &images,
            emby_app::cover_generator::BatchGenerateParams {
                target_keys: Some(keys),
                force: false,
            },
            None,
            None,
        )
        .await
        .unwrap()
    };
    assert!(batch(Vec::new()).await.results.is_empty());
    let missing = format!("collection:{}", i64::MAX);
    let selected = batch(vec![
        excluded_key.clone(),
        manual_key.clone(),
        format!("library:0{manual_lib}"),
        missing.clone(),
    ])
    .await;
    assert_eq!(selected.failed, 1);
    assert_eq!(selected.results.len(), 3);
    assert_eq!(selected.results[0].target_key, missing);
    assert_eq!(selected.results[1].target_key, excluded_key);
    assert_eq!(selected.results[2].target_key, manual_key);
    let reads: Vec<String> = sqlx::query_scalar(
        r#"SELECT statement FROM pg_prepared_statements
           WHERE (statement LIKE 'SELECT % FROM "libraries"%' OR statement LIKE 'SELECT % FROM "collections"%')
             AND statement NOT LIKE '%pg_prepared_statements%'"#,
    )
    .fetch_all(&scoped.db)
    .await
    .unwrap();
    assert_eq!(reads.len(), 2, "{reads:?}");
    for read in reads {
        assert!(read.contains("WHERE") && read.contains("ANY("), "{read}");
        if read.contains(r#"FROM "libraries""#) {
            assert!(
                !read.contains("options") && !read.contains("paths"),
                "{read}"
            );
        }
    }

    // Pre-generate regen_lib so it starts with IsGeneratedCover=true.
    let regen_init = app
        .post_auth("/Linlang/CoverGenerator/Generate", &admin_token)
        .json(&json!({ "TargetKey": regen_key, "SaveConfig": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(regen_init.status(), 200);

    // Inspect initial config statuses.
    let cfg_before: Value = app
        .get_auth("/Linlang/CoverGenerator/Config", &admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        find_target(&cfg_before, &manual_key)["HasManualCover"],
        true
    );
    assert_eq!(
        find_target(&cfg_before, &excluded_key)["Config"]["Excluded"],
        true
    );
    assert_eq!(
        find_target(&cfg_before, &empty_key)["HasPrimaryImage"],
        false
    );
    assert_eq!(
        find_target(&cfg_before, &regen_key)["IsGeneratedCover"],
        true
    );

    // Run batch with Force=false -> manual skipped, excluded skipped, empty + regen generated.
    let batch_resp = app
        .post_auth("/Linlang/CoverGenerator/GenerateBatch", &admin_token)
        .json(&json!({
            "TargetKeys": [&manual_key, &excluded_key, &empty_key, &regen_key],
            "Force": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(batch_resp.status(), 200);
    let batch_body: Value = batch_resp.json().await.unwrap();
    assert_eq!(batch_body["Generated"], 2);
    assert_eq!(batch_body["SkippedManual"], 1);
    assert_eq!(batch_body["SkippedExcluded"], 1);
    assert_eq!(batch_body["Failed"], 0);
    assert_eq!(
        find_batch_item(&batch_body, &manual_key)["Status"],
        "skipped_manual"
    );
    assert_eq!(
        find_batch_item(&batch_body, &excluded_key)["Status"],
        "skipped_excluded"
    );
    assert_eq!(
        find_batch_item(&batch_body, &empty_key)["Status"],
        "generated"
    );
    assert_eq!(
        find_batch_item(&batch_body, &regen_key)["Status"],
        "generated"
    );

    // Manual cover tag must be untouched; excluded library must still have no image row.
    let (_, manual_tag_after_safe) = emby_db::repo::images::get_owner_image_path_and_tag(
        &pool, "Library", manual_lib, "Primary", 0,
    )
    .await
    .unwrap()
    .expect("manual cover still present");
    assert_eq!(manual_tag_after_safe, manual_tag_before);
    assert!(
        emby_db::repo::images::get_owner_image_path_and_tag(
            &pool,
            "Library",
            excluded_lib,
            "Primary",
            0
        )
        .await
        .unwrap()
        .is_none()
    );
    assert!(
        emby_db::repo::images::get_owner_image_path_and_tag(
            &pool, "Library", empty_lib, "Primary", 0
        )
        .await
        .unwrap()
        .is_some()
    );

    // Run batch with Force=true -> overrides manual cover, still respects explicit exclusion.
    let force_resp = app
        .post_auth("/Linlang/CoverGenerator/GenerateBatch", &admin_token)
        .json(&json!({
            "TargetKeys": [&manual_key, &excluded_key],
            "Force": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(force_resp.status(), 200);
    let force_body: Value = force_resp.json().await.unwrap();
    assert_eq!(force_body["Generated"], 1);
    assert_eq!(force_body["SkippedManual"], 0);
    assert_eq!(force_body["SkippedExcluded"], 1);
    assert_eq!(force_body["Failed"], 0);
    assert_eq!(
        find_batch_item(&force_body, &manual_key)["Status"],
        "generated"
    );
    assert_eq!(
        find_batch_item(&force_body, &excluded_key)["Status"],
        "skipped_excluded"
    );

    let (_, manual_tag_after_force) = emby_db::repo::images::get_owner_image_path_and_tag(
        &pool, "Library", manual_lib, "Primary", 0,
    )
    .await
    .unwrap()
    .expect("forced cover stored");
    assert_ne!(manual_tag_after_force, manual_tag_before);

    let cfg_after_force: Value = app
        .get_auth("/Linlang/CoverGenerator/Config", &admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        find_target(&cfg_after_force, &manual_key)["IsGeneratedCover"],
        true
    );
    assert_eq!(
        find_target(&cfg_after_force, &manual_key)["HasManualCover"],
        false
    );

    for lib_id in [manual_lib, excluded_lib, empty_lib, regen_lib] {
        let _ = emby_db::repo::libraries::delete(&pool, lib_id).await;
    }
    let _ = emby_db::repo::users::delete(&pool, admin_id).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn cover_generator_requires_admin_and_rejects_bad_font_uploads() {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = &Uuid::new_v4().simple().to_string()[..8];

    let (admin_id, admin_token, _) = app
        .create_and_login_user(&pool, &format!("cg_sec_admin_{suffix}"), true)
        .await;
    let (member_id, member_token, _) = app
        .create_and_login_user(&pool, &format!("cg_sec_member_{suffix}"), false)
        .await;

    // 1. Non-admin receives 403 Forbidden on every /Linlang/CoverGenerator/* endpoint.
    assert_eq!(
        app.get_auth("/Linlang/CoverGenerator/Config", &member_token)
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        app.post_auth("/Linlang/CoverGenerator/Config", &member_token)
            .json(&json!({}))
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        app.post_auth("/Linlang/CoverGenerator/Preview", &member_token)
            .json(&json!({ "TargetKey": "library:1" }))
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        app.post_auth("/Linlang/CoverGenerator/Generate", &member_token)
            .json(&json!({ "TargetKey": "library:1" }))
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        app.post_auth("/Linlang/CoverGenerator/GenerateBatch", &member_token)
            .json(&json!({ "Force": false }))
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        app.get_auth("/Linlang/CoverGenerator/Fonts", &member_token)
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        app.post_auth(
            "/Linlang/CoverGenerator/Fonts?filename=test.ttf",
            &member_token
        )
        .body(b"invalid".to_vec())
        .send()
        .await
        .unwrap()
        .status(),
        403
    );
    assert_eq!(
        app.delete_auth("/Linlang/CoverGenerator/Fonts/test.ttf", &member_token)
            .send()
            .await
            .unwrap()
            .status(),
        403
    );

    // 2. Admin bad font uploads (path traversal, invalid extensions, invalid bytes) -> 400.
    for query in [
        "filename=../evil.ttf",
        "filename=sub/evil.ttf",
        "filename=.hidden.ttf",
        "filename=bad.woff2",
        "filename=broken.ttf",
    ] {
        let resp = app
            .post_auth(
                &format!("/Linlang/CoverGenerator/Fonts?{query}"),
                &admin_token,
            )
            .header(CONTENT_TYPE, "application/octet-stream")
            .body(b"definitely-not-a-valid-font".to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 400, "expected 400 for query '{query}'");
    }

    let bad_multipart = reqwest::multipart::Form::new().part(
        "file",
        reqwest::multipart::Part::bytes(b"not-a-font".to_vec()).file_name("../escape.ttf"),
    );
    let bad_mp_resp = app
        .post_auth("/Linlang/CoverGenerator/Fonts", &admin_token)
        .multipart(bad_multipart)
        .send()
        .await
        .unwrap();
    assert_eq!(bad_mp_resp.status(), 400);

    // 3. Path traversal and built-in IDs rejected on DELETE -> 400.
    for bad_delete in ["..%2Fevil.ttf", "a..b.ttf", "smiley-sans"] {
        let resp = app
            .delete_auth(
                &format!("/Linlang/CoverGenerator/Fonts/{bad_delete}"),
                &admin_token,
            )
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 400, "expected 400 deleting '{bad_delete}'");
    }

    // 4. Exercise successful upload and deletion even on a headless host.
    {
        let font_bytes = cover_font::build_test_ttf_bytes(&[('A', 600)], &[]);
        let upload_name = format!("UploadTest_{suffix}.ttf");
        let form = reqwest::multipart::Form::new().part(
            "file",
            reqwest::multipart::Part::bytes(font_bytes).file_name(upload_name.clone()),
        );
        let upload_resp = app
            .post_auth("/Linlang/CoverGenerator/Fonts", &admin_token)
            .multipart(form)
            .send()
            .await
            .unwrap();
        assert_eq!(upload_resp.status(), 200);
        let upload_body: Value = upload_resp.json().await.unwrap();
        let expected_id = format!("custom:{upload_name}");
        assert_eq!(
            upload_body["Font"]["Id"].as_str(),
            Some(expected_id.as_str())
        );
        assert_eq!(upload_body["Font"]["IsCustom"], true);
        assert_eq!(upload_body["Font"]["Available"], true);

        let listed: Vec<Value> = app
            .get_auth("/Linlang/CoverGenerator/Fonts", &admin_token)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(
            listed
                .iter()
                .any(|f| f["Id"].as_str() == Some(expected_id.as_str()))
        );

        let del_resp = app
            .delete_auth(
                &format!("/Linlang/CoverGenerator/Fonts/{expected_id}"),
                &admin_token,
            )
            .send()
            .await
            .unwrap();
        assert_eq!(del_resp.status(), 204);

        let del_again = app
            .delete_auth(
                &format!("/Linlang/CoverGenerator/Fonts/{expected_id}"),
                &admin_token,
            )
            .send()
            .await
            .unwrap();
        assert_eq!(del_again.status(), 404);
    }

    // The shared boxsets cover only needs policy data for active accounts.
    use emby_db::repo::users;
    let policies = crate::common::test_pool_with_size(1).await;
    let mut policy = users::get_policy(&pool, member_id).await.unwrap().unwrap();
    policy["BlockedTags"] = json!([suffix]);
    users::update_policy(&pool, member_id, &policy)
        .await
        .unwrap();
    {
        let tx = emby_db::begin_tx(&policies).await.unwrap();
        let active = users::list_active_non_admin_cover_policies_tx(&tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        assert!(active.iter().any(|entry| entry.policy == policy));
    }
    policy["IsDisabled"] = json!(true);
    users::update_policy(&pool, member_id, &policy)
        .await
        .unwrap();
    let tx = emby_db::begin_tx(&policies).await.unwrap();
    let active = users::list_active_non_admin_cover_policies_tx(&tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert!(!active.iter().any(|entry| entry.policy == policy));
    let reads: Vec<String> = sqlx::query_scalar(
        r#"SELECT statement FROM pg_prepared_statements
           WHERE statement LIKE 'SELECT % FROM "users" WHERE%'
             AND statement NOT LIKE '%pg_prepared_statements%'"#,
    )
    .fetch_all(&policies)
    .await
    .unwrap();
    assert_eq!(reads.len(), 1, "{reads:?}");
    assert!(reads[0].contains("policy"));
    for unused in ["password_hash", "configuration", "name", "ORDER BY"] {
        assert!(!reads[0].contains(unused), "{reads:?}");
    }
    let _ = users::delete(&pool, admin_id).await;
    let _ = users::delete(&pool, member_id).await;

    crate::common::with_isolated_app(|app, pool| async move {
        if let Err(error) = cover_closeout(&app, &pool).await {
            panic!("cover closeout failed: {error:#}");
        }
    })
    .await;
}

async fn cover_closeout(app: &TestApp, pool: &sqlx::PgPool) -> anyhow::Result<()> {
    use emby_db::repo::{collections, items, users};

    let (_, admin, _) = app
        .create_and_login_user(pool, "closeout-admin", true)
        .await;
    let library = insert_test_library(pool, "Closeout", "movies").await;
    let empty = insert_test_library(pool, "Decoration", "movies").await;
    let movie = cover_movie(app, pool, &admin, library, "Contributor").await?;
    let safe = items::insert(
        pool,
        &empty_media_insert("Visible".into(), "Movie", library),
    )
    .await?;
    let collection =
        collections::insert_with_items(pool, "Visible set", None, &[movie, safe], false).await?;
    let key = format!("library:{library}");
    let tag = generated_tag(app, &admin, &key).await?;
    let collection_tag = generated_tag(app, &admin, &format!("collection:{collection}")).await?;
    generated_tag(app, &admin, &format!("library:{empty}")).await?;
    for (id, status) in [(library, 404), (empty, 200)] {
        let url = format!("/Items/{id}/Images/Primary");
        assert_eq!(app.get(&url).send().await?.status(), status);
        assert_eq!(app.get_auth(&url, &admin).send().await?.status(), 200);
    }
    cover_cache_headers(app, &admin, library, &tag).await?;
    let (viewer, token, _) = app
        .create_and_login_user(pool, "closeout-viewer", false)
        .await;
    projected_tags(
        app,
        viewer,
        &token,
        library,
        collection,
        Some((&tag, &collection_tag)),
    )
    .await?;
    stale_publication(app, pool, &admin, library, viewer, &tag).await?;
    projected_tags(app, viewer, &token, library, collection, None).await?;
    snapshot_authorization(pool, library, movie, viewer).await?;
    reordered_cover(app, pool, &admin, &token, library, movie, &tag).await?;
    users::update_policy(pool, viewer, &json!({})).await?;
    dynamic_chart_cover(app, pool, &admin).await?;
    series_and_pinned_rules(app, pool, &admin, viewer, &token).await?;
    Ok(())
}

fn assert_generated_headers(response: &reqwest::Response) -> anyhow::Result<()> {
    assert_eq!(response.headers()[CACHE_CONTROL], "private, no-cache");
    let vary = response
        .headers()
        .get_all(reqwest::header::VARY)
        .iter()
        .map(|v| v.to_str())
        .collect::<Result<Vec<_>, _>>()?
        .join(",");
    for header in ["X-Emby-Token", "X-Emby-Authorization", "Authorization"] {
        assert!(
            vary.split(',')
                .any(|v| v.trim().eq_ignore_ascii_case(header)),
            "{vary}"
        );
    }
    Ok(())
}

fn head_auth(app: &TestApp, path: &str, token: &str) -> reqwest::RequestBuilder {
    app.client.head(format!("{}{path}", app.base_url)).header(
        "X-Emby-Authorization",
        crate::common::emby_auth_header(token),
    )
}

async fn cover_cache_headers(app: &TestApp, token: &str, id: i64, tag: &str) -> anyhow::Result<()> {
    for suffix in ["", "&maxWidth=96&format=png"] {
        let path = format!("/Items/{id}/Images/Primary?tag={tag}{suffix}");
        let original = app.get_auth(&path, token).send().await?;
        assert_eq!(original.status(), 200);
        assert_generated_headers(&original)?;
        let head = head_auth(app, &path, token).send().await?;
        assert_eq!(head.status(), 200);
        assert_generated_headers(&head)?;
        let cached = app
            .get_auth(&path, token)
            .header(
                reqwest::header::IF_NONE_MATCH,
                original.headers()[ETAG].clone(),
            )
            .send()
            .await?;
        assert_eq!(cached.status(), 304);
        assert_generated_headers(&cached)?;
    }
    Ok(())
}

async fn projected_tags(
    app: &TestApp,
    viewer: Uuid,
    token: &str,
    library: i64,
    collection: i64,
    expected: Option<(&str, &str)>,
) -> anyhow::Result<()> {
    let library_id = library.to_string();
    let check = |item: &Value, expected: Option<&str>| {
        assert_eq!(item["ImageTags"]["Primary"].as_str(), expected, "{item}");
        if expected.is_none() {
            assert!(item.get("PrimaryImageTag").is_none(), "{item}");
        }
    };
    for url in [
        format!("/Users/{viewer}/Views"),
        "/Library/MediaFolders".into(),
    ] {
        let page: Value = app
            .get_auth(&url, token)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let item = page["Items"]
            .as_array()
            .and_then(|items| items.iter().find(|item| item["Id"] == library_id))
            .ok_or_else(|| anyhow::anyhow!("missing library in {page}"))?;
        check(item, expected.map(|pair| pair.0));
    }
    for (id, tag) in [
        (library, expected.map(|p| p.0)),
        (collection, expected.map(|p| p.1)),
    ] {
        let path = format!("/Users/{viewer}/Items/{id}");
        let item: Value = app
            .get_auth(&path, token)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        check(&item, tag);
    }
    Ok(())
}

async fn stale_publication(
    app: &TestApp,
    pool: &sqlx::PgPool,
    admin: &str,
    library: i64,
    viewer: Uuid,
    original: &str,
) -> anyhow::Result<()> {
    use emby_app::cover_generator::load_config;
    let store = app.state.image_store();
    let before = load_config(&store).await?;
    let mut writer = pool.begin().await?;
    let pid: i32 =
        sqlx::query_scalar("SELECT pg_backend_pid() FROM libraries WHERE id=$1 FOR NO KEY UPDATE")
            .bind(library)
            .fetch_one(&mut *writer)
            .await?;
    let request = app
        .post_auth("/Linlang/CoverGenerator/Generate", admin)
        .json(&json!({"TargetKey":format!("library:{library}"),"Title":"Stale attempt"}))
        .send();
    let (response, released) = tokio::join!(request, async {
        let (_, sql) = crate::common::wait_for_blocked_query(&mut writer, pid).await?;
        assert!(sql.contains("libraries"), "{sql}");
        sqlx::query("UPDATE users SET policy = $1 WHERE id = $2")
            .bind(json!({"BlockedTags":["restricted"]}))
            .bind(viewer)
            .execute(&mut *writer)
            .await?;
        writer.commit().await?;
        anyhow::Ok(())
    });
    released?;
    assert_eq!(response?.status(), 409);
    assert_eq!(load_config(&store).await?, before);
    let row =
        emby_db::repo::images::get_owner_image(pool, "Library", library, "Primary", 0).await?;
    assert_eq!(row.as_ref().map(|image| image.tag.as_str()), Some(original));
    Ok(())
}

async fn snapshot_authorization(
    pool: &sqlx::PgPool,
    library: i64,
    movie: i64,
    viewer: Uuid,
) -> anyhow::Result<()> {
    use emby_app::cover_generator::viewer_can_read_primary_tx;
    use emby_db::{DbTransaction, repo::users};

    let change = "UPDATE media_entities SET tags=$1 WHERE primary_version_id=$2";
    sqlx::query(change)
        .bind(json!(["restricted", "blue"]))
        .bind(movie)
        .execute(pool)
        .await?;
    let snapshot = DbTransaction::begin_repeatable_read_read_only(pool).await?;
    let old = users::cover_policies_tx(&snapshot, &[viewer])
        .await?
        .remove(&viewer);
    assert_eq!(old, Some(json!({"BlockedTags":["restricted"]})));
    // Both committed states deny access. Only the old policy paired with
    // the new tags would allow this viewer.
    users::update_policy(pool, viewer, &json!({"BlockedTags":["blue"]})).await?;
    sqlx::query(change)
        .bind(json!(["blue"]))
        .bind(movie)
        .execute(pool)
        .await?;
    assert!(!viewer_can_read_primary_tx(&snapshot, library, viewer).await?);
    snapshot.commit().await?;
    let fresh = DbTransaction::begin_repeatable_read_read_only(pool).await?;
    assert!(!viewer_can_read_primary_tx(&fresh, library, viewer).await?);
    // A policy-only grant must not bleed into this established snapshot.
    users::update_policy(pool, viewer, &json!({})).await?;
    assert!(!viewer_can_read_primary_tx(&fresh, library, viewer).await?);
    fresh.commit().await?;
    let granted = DbTransaction::begin_repeatable_read_read_only(pool).await?;
    assert!(viewer_can_read_primary_tx(&granted, library, viewer).await?);
    granted.commit().await?;
    users::update_policy(pool, viewer, &json!({"BlockedTags":["blue"]})).await?;
    Ok(())
}

async fn reordered_cover(
    app: &TestApp,
    pool: &sqlx::PgPool,
    admin: &str,
    token: &str,
    library: i64,
    movie: i64,
    first_tag: &str,
) -> anyhow::Result<()> {
    use emby_db::repo::{images, items};
    let entity = items::entity_id_for_version(pool, movie)
        .await?
        .ok_or_else(|| anyhow::anyhow!("missing poster entity"))?;
    let poster = images::get_owner_image(pool, "Entity", entity, "Primary", 0)
        .await?
        .ok_or_else(|| anyhow::anyhow!("missing poster"))?;
    let movie_path = format!("/Items/{movie}/Images/Primary?tag={}", poster.tag);
    let response = app
        .get_auth(&movie_path, admin)
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(
        response.headers()[CACHE_CONTROL],
        "private, max-age=31536000, immutable"
    );
    images::upsert_owner_image(
        pool,
        "Library",
        library,
        "Primary",
        1,
        &poster.path,
        &poster.tag,
        poster.width,
        poster.height,
        poster.size,
        "png",
    )
    .await?;
    assert!(images::swap_owner_image_index(pool, "Library", library, "Primary", 0, 1).await?);
    let path = format!("/Items/{library}/Images/Primary");
    let moved = format!("{path}/1");
    assert_eq!(app.get_auth(&moved, token).send().await?.status(), 404);
    assert_eq!(head_auth(app, &moved, token).send().await?.status(), 404);
    let listed: Vec<Value> = app
        .get_auth(&format!("/Items/{library}/Images"), token)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0]["Path"], poster.path);
    let manual: Value = app
        .get_auth("/Library/MediaFolders", token)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let library_id = library.to_string();
    let folders = manual["Items"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("missing folders"))?;
    assert!(
        folders
            .iter()
            .any(|item| { item["Id"] == library_id && item["ImageTags"]["Primary"] == poster.tag }),
        "{manual}"
    );
    let key = format!("library:{library}");
    let second = generated_tag(app, admin, &key).await?;
    assert_ne!(first_tag, second);
    images::delete_owner_images(pool, "Library", library, "Primary", Some(0)).await?;
    let cfg: Value = app
        .get_auth("/Linlang/CoverGenerator/Config", admin)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let target = find_target(&cfg, &key);
    assert_eq!(target["CurrentImageTag"], first_tag);
    assert_eq!(target["IsGeneratedCover"], true);
    assert_eq!(target["HasManualCover"], false);
    assert_eq!(app.get_auth(&path, token).send().await?.status(), 404);
    Ok(())
}

async fn dynamic_chart_cover(
    app: &TestApp,
    pool: &sqlx::PgPool,
    admin: &str,
) -> anyhow::Result<()> {
    use emby_db::repo::{external_lists as lists, items};
    let library = insert_test_library(pool, "Chart", "movies").await;
    let pin = items::insert(pool, &empty_media_insert("Pinned".into(), "Movie", library)).await?;
    let local = cover_movie(app, pool, admin, library, "Local").await?;
    let input = lists::NewExternalList {
        name: "Chart with gaps",
        provider: "tmdb_list",
        source_url: "",
        source_list_id: "12",
        output_mode: "collection",
        target_library_id: None,
        target_collection_id: None,
        show_missing_items: true,
        collection_type: "movies",
        source_library_ids: Some(&[library]),
        pinned_item_ids: &[pin],
        max_items: Some(2),
        auto_refresh_hours: 24,
        enabled: true,
    };
    let (list, id) = lists::insert_with_collection(pool, &input, None, None, false).await?;
    let entry = |position, tmdb: &str| lists::UpsertExternalListItem {
        position,
        media_type: "Movie".into(),
        title: format!("Movie {tmdb}"),
        original_title: None,
        production_year: None,
        community_rating: None,
        overview: None,
        tmdb_id: Some(tmdb.into()),
        imdb_id: None,
        poster_url: None,
        backdrop_url: None,
        genres: json!([]),
        enriched_language: None,
    };
    let (list, _) = lists::publish_sync(
        pool,
        &list,
        lists::SyncChange::Fetched {
            items: &[entry(1, "810001")],
            misses: &[],
            matched: 1,
            versions: Some(&[pin, local]),
            at: chrono::Utc::now(),
        },
    )
    .await?;
    let key = format!("collection:{id}");
    let path = format!("/Items/{id}/Images/Primary");
    generated_tag(app, admin, &key).await?;
    assert_eq!(app.get_auth(&path, admin).send().await?.status(), 200);
    lists::publish_sync(
        pool,
        &list,
        lists::SyncChange::Fetched {
            items: &[entry(1, "810002"), entry(2, "810001")],
            misses: &[],
            matched: 1,
            versions: Some(&[pin, local]),
            at: chrono::Utc::now(),
        },
    )
    .await?;
    // The committed set still contains X. A displayed missing item now
    // consumes the only slot after P, which has no artwork of its own.
    assert_eq!(selected_posters(app, &key, &[local]).await?, 0);
    assert_eq!(app.get_auth(&path, admin).send().await?.status(), 404);
    Ok(())
}

async fn selected_posters(app: &TestApp, key: &str, pins: &[i64]) -> anyhow::Result<usize> {
    use emby_app::cover_generator::{
        CoverSelectionMode, collect_target_posters, resolve_target_descriptor,
    };
    let store = app.state.image_store();
    let target = resolve_target_descriptor(&store, key).await?;
    Ok(collect_target_posters(
        &store,
        &target,
        CoverSelectionMode::TopRated,
        pins,
        &[],
        false,
        0,
        2,
    )
    .await?
    .len())
}

async fn cover_rule(app: &TestApp, admin: &str, name: &str, config: Value) -> anyhow::Result<i64> {
    let body: Value = app
        .post_auth("/Linlang/VirtualLibraries", admin)
        .json(&json!({"Name":name,"CollectionType":"tvshows","Config":config}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    Ok(body["Id"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("missing virtual ID"))?
        .parse()?)
}

async fn verify_cover_taste_scopes(
    pool: &sqlx::PgPool,
    viewer: Uuid,
    library: i64,
    series: i64,
    episode: i64,
) -> anyhow::Result<()> {
    use emby_db::{
        DbTransaction,
        repo::{items, playstate},
    };
    playstate::set_favorite(pool, viewer, series, true).await?;
    playstate::set_favorite(pool, viewer, episode, true).await?;
    let expected = items::load_user_taste_profile(pool, viewer, 30, &[library]).await?;
    assert_eq!(expected.seed_count, 1);
    let tx = DbTransaction::begin_repeatable_read_read_only(pool).await?;
    let scopes = [(viewer, 30, vec![library]), (viewer, 30, vec![])];
    let profiles = items::UserTasteProfile::cover_batch_tx(&tx, &scopes).await?;
    tx.commit().await?;
    assert_eq!(profiles, [expected, items::UserTasteProfile::default()]);
    Ok(())
}

async fn series_and_pinned_rules(
    app: &TestApp,
    pool: &sqlx::PgPool,
    admin: &str,
    alice: Uuid,
    token: &str,
) -> anyhow::Result<()> {
    use emby_db::repo::{items, users};

    let (bob, bob_token, _) = app.create_and_login_user(pool, "closeout-bob", false).await;
    users::update_policy(pool, alice, &json!({"BlockedTags":["horror"]})).await?;
    users::update_policy(
        pool,
        bob,
        &json!({"BlockedTags":["kids"],"IsTagBlockingModeInclusive":true}),
    )
    .await?;
    let library = insert_test_library(pool, "UHD shows", "tvshows").await;
    let mut show = empty_media_insert("Shared series".into(), "Series", library);
    show.is_folder = true;
    show.is_synthetic = true;
    show.path = None;
    show.tags = json!(["kids"]);
    let series = items::insert(pool, &show).await?;
    app.post_auth(&format!("/Items/{series}/Images/Primary"), admin)
        .body(MOVIE_POSTER_PNG_B64)
        .send()
        .await?
        .error_for_status()?;
    let episode = |index: i32, tags| {
        let mut ep = empty_media_insert(format!("UHD {index}"), "Episode", library);
        ep.parent_id = Some(series);
        ep.series_id = Some(series);
        ep.index_number = Some(index);
        ep.parent_index_number = Some(1);
        ep.width = Some(3840);
        ep.height = Some(2160);
        ep.tags = tags;
        ep
    };
    let first = items::insert(pool, &episode(1, json!(["drama"]))).await?;
    verify_cover_taste_scopes(pool, alice, library, series, first).await?;
    let id = cover_rule(
        app,
        admin,
        "UHD",
        json!({
            "SourceLibraryIds":[library.to_string()], "Resolution":"4k"
        }),
    )
    .await?;
    let key = format!("library:{id}");
    assert_eq!(selected_posters(app, &key, &[]).await?, 0);
    assert_eq!(selected_posters(app, &key, &[series]).await?, 0);
    // Alice qualifies through E1, Bob through E2. No common episode exists.
    items::insert(pool, &episode(2, json!(["kids", "horror"]))).await?;
    assert_eq!(selected_posters(app, &key, &[]).await?, 1);
    generated_tag(app, admin, &key).await?;
    for viewer in [token, bob_token.as_str()] {
        let path = format!("/Items/{id}/Images/Primary");
        assert_eq!(app.get_auth(&path, viewer).send().await?.status(), 200);
    }
    let pinned = cover_rule(
        app,
        admin,
        "Pinned",
        json!({
            "SourceLibraryIds":[library.to_string()], "MinCommunityRating":9.9,
            "PinnedItemIds":[series.to_string()]
        }),
    )
    .await?;
    let key = format!("library:{pinned}");
    assert_eq!(selected_posters(app, &key, &[series]).await?, 1);
    let tag = generated_tag(app, admin, &key).await?;
    cover_cache_headers(app, token, pinned, &tag).await?;
    Ok(())
}
