//! PG19 regression tests for:
//! 1. Unified `search_text` superset & `enable_chinese_search` toggle parity
//!    (Traditional/Simplified/Pinyin/1-character titles/raw-SQL fallback/no path matching).
//! 2. Trigger-maintained `media_versions.has_subtitles` across all stream mutation paths.
//! 3. PG19 planner verification for pruned indexes and the path-only stream GIN.
//! 4. Short and mixed-length search branches across items, people, taxonomy and collections.
//! 5. Home, TV browse and person-credit page plans against an analyzed catalog.
//! 6. Full TV scan statement counts and the rows changed by one replacement.

use serde_json::json;
use sqlx::Connection;
use uuid::Uuid;

use crate::common::{TestApp, test_database_url, test_pool};
use emby_db::repo::VisibilityPolicy;
use emby_db::repo::items::{self, ItemQuery, MediaItemInsert};

async fn explain_plan(tx: &mut sqlx::Transaction<'_, sqlx::Postgres>, sql: &str) -> String {
    let rows: Vec<(String,)> = sqlx::query_as(sqlx::AssertSqlSafe(format!("EXPLAIN {sql}")))
        .fetch_all(&mut **tx)
        .await
        .unwrap();
    rows.into_iter()
        .map(|(l,)| l)
        .collect::<Vec<_>>()
        .join("\n")
}

fn movie_insert(
    library_id: i64,
    name: &str,
    path: String,
    media_streams: serde_json::Value,
    people: serde_json::Value,
) -> MediaItemInsert {
    MediaItemInsert {
        name: name.to_string(),
        sort_name: Some(name.to_lowercase()),
        item_type: "Movie".to_string(),
        path: Some(path),
        library_id,
        container: Some("mkv".to_string()),
        size: Some(2048),
        media_sources: json!([]),
        media_streams,
        people,
        genres: json!(["Sci-Fi", "Drama"]),
        studios: json!([{"Name": "TestStudio"}]),
        tags: json!(["classic"]),
        ..Default::default()
    }
}

#[tokio::test]
#[ignore]
async fn test_search_text_superset_and_chinese_toggle_parity() {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let (admin_id, token, _) = app
        .create_and_login_user(&pool, &format!("srch_{suffix}"), true)
        .await;

    let lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("SearchParityLib_{suffix}"),
        "movies",
        &json!([format!("/tmp/search_parity_{suffix}")]),
        &json!({}),
    )
    .await
    .unwrap();
    let tv_lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("SearchParityTv_{suffix}"),
        "tvshows",
        &json!([format!("/tmp/search_parity_tv_{suffix}")]),
        &json!({}),
    )
    .await
    .unwrap();

    let trad_actor_key = format!("tmdb:trad-actor-{suffix}");
    let trad_actor_name = format!("周星馳{suffix}");
    let path_only_token = format!("RawPathOnlyToken{suffix}");

    // 1. Seed movies via standard repo insert (populates unified search_text)
    emby_db::repo::items::insert(
        &pool,
        &movie_insert(
            lib_id,
            "龍珠改",
            format!("/tmp/search_parity_{suffix}/{path_only_token}/dragon.mkv"),
            json!([]),
            json!([{"Id": trad_actor_key, "Name": trad_actor_name, "Type": "Actor"}]),
        ),
    )
    .await
    .unwrap();

    for (title, fname) in [
        ("流浪地球", "earth.mkv"),
        ("X", "single_x.mkv"),
        ("M", "single_m.mkv"),
        ("龙", "single_han.mkv"),
        ("三体：黑暗森林", "santi.mkv"),
        (&format!("ΝΙΚΟΣ {suffix}"), "greek.mkv"),
    ] {
        emby_db::repo::items::insert(
            &pool,
            &movie_insert(
                lib_id,
                title,
                format!("/tmp/search_parity_{suffix}/{fname}"),
                json!([]),
                json!([]),
            ),
        )
        .await
        .unwrap();
    }

    // Seed Greek uppercase person (`ΝΙΚΟΣ`) to verify Rust vs PG libc LOWER() final-sigma parity
    let greek_actor_key = format!("tmdb:greek-{suffix}");
    let greek_actor_name = format!("ΝΙΚΟΣ {suffix}");
    emby_db::repo::items::insert(
        &pool,
        &movie_insert(
            lib_id,
            &format!("Greek Host {suffix}"),
            format!("/tmp/search_parity_{suffix}/greek_host.mkv"),
            json!([]),
            json!([{"Id": greek_actor_key, "Name": greek_actor_name, "Type": "Actor"}]),
        ),
    )
    .await
    .unwrap();

    // Seed an Episode whose path contains the path-only token (must NOT match SearchTerm)
    emby_db::repo::items::insert(
        &pool,
        &MediaItemInsert {
            name: "Ordinary Episode".to_string(),
            sort_name: Some("ordinary episode".to_string()),
            item_type: "Episode".to_string(),
            path: Some(format!(
                "/tmp/search_parity_tv_{suffix}/{path_only_token}_S01E01.mkv"
            )),
            library_id: tv_lib_id,
            container: Some("mkv".to_string()),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    // 2. Raw SQL insert omitting `search_text` -> PG BEFORE INSERT trigger must populate fallback
    let raw_movie_name = format!("RawSqlMovie{suffix}");
    let raw_ent_id: i64 = sqlx::query_scalar(
        "WITH c AS (INSERT INTO content_identities(type) VALUES ('Movie') RETURNING id) INSERT INTO media_entities (library_id, name, type, is_folder, content_id) SELECT $1,$2,'Movie',FALSE,id FROM c RETURNING id",
    )
    .bind(lib_id)
    .bind(&raw_movie_name)
    .fetch_one(&pool)
    .await
    .unwrap();
    let raw_pres_id: i64 = sqlx::query_scalar(
        "INSERT INTO media_presentations (entity_id, library_id) VALUES ($1, $2) RETURNING id",
    )
    .bind(raw_ent_id)
    .bind(lib_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO media_versions (entity_id, presentation_id, library_id, path) VALUES ($1, $2, $3, $4)",
    )
    .bind(raw_ent_id)
    .bind(raw_pres_id)
    .bind(lib_id)
    .bind(format!("/tmp/search_parity_{suffix}/raw_sql.mkv"))
    .execute(&pool)
    .await
    .unwrap();

    // Raw SQL person insert omitting `search_text` + credit
    let raw_actor_key = format!("raw-actor-{suffix}");
    let raw_actor_name = format!("RawSqlActor{suffix}");
    sqlx::query("INSERT INTO people (identity_key, name) VALUES ($1, $2)")
        .bind(&raw_actor_key)
        .bind(&raw_actor_name)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO person_credits (entity_id, ordinal, person_id, credited_name, role, person_type)
         SELECT $1,0,id,$3,'Lead','Actor' FROM people WHERE identity_key=$2",
    )
    .bind(raw_ent_id)
    .bind(&raw_actor_key)
    .bind(&raw_actor_name)
    .execute(&pool)
    .await
    .unwrap();

    // Collection with Traditional Chinese name + raw SQL collection omitting search_text
    let col_name = format!("龍珠合集{suffix}");
    emby_db::repo::collections::insert(&pool, &col_name, Some(admin_id), false)
        .await
        .unwrap();
    let raw_col_name = format!("RawSqlCol{suffix}");
    sqlx::query("INSERT INTO collections (name, user_id) VALUES ($1, $2)")
        .bind(&raw_col_name)
        .bind(admin_id)
        .execute(&pool)
        .await
        .unwrap();

    let query_names = |term: &str, enable_chinese: bool, libs: Vec<i64>| {
        let pool = pool.clone();
        let term = term.to_string();
        async move {
            let res = emby_db::repo::items::query_items(
                &pool,
                &ItemQuery {
                    library_ids: Some(libs),
                    name_contains: Some(term),
                    enable_chinese_search: enable_chinese,
                    collapse_media_versions: true,
                    limit: Some(50),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            res.items.into_iter().map(|r| r.name).collect::<Vec<_>>()
        }
    };

    // 3. enable_chinese_search = true parity checks
    for (term, expected) in [
        ("龙珠改", "龍珠改"),
        ("龍珠改", "龍珠改"),
        ("lzg", "龍珠改"),
        ("三体 黑暗森林", "三体：黑暗森林"),
        ("X", "X"),
        ("M", "M"),
        ("龙", "龙"),
        (raw_movie_name.as_str(), raw_movie_name.as_str()),
    ] {
        let got = query_names(term, true, vec![lib_id, tv_lib_id]).await;
        assert!(
            got.iter().any(|n| n == expected),
            "enable_chinese_search=true term={term:?} expected {expected:?}, got {got:?}"
        );
    }

    // Path-only token must NOT match Movies or Episodes (Emby-native metadata-only SearchTerm)
    let path_hits_on = query_names(&path_only_token, true, vec![lib_id, tv_lib_id]).await;
    assert!(
        path_hits_on.is_empty(),
        "SearchTerm must not match raw media_versions.path (chinese=true), got {path_hits_on:?}"
    );
    let path_hits_off = query_names(&path_only_token, false, vec![lib_id, tv_lib_id]).await;
    assert!(
        path_hits_off.is_empty(),
        "SearchTerm must not match raw media_versions.path (chinese=false), got {path_hits_off:?}"
    );

    // 4. enable_chinese_search = false strict parity (no pinyin or T->S leak!)
    let exact_trad = query_names("龍珠改", false, vec![lib_id]).await;
    assert_eq!(exact_trad, vec!["龍珠改"]);

    let simp_on_trad_off = query_names("龙珠改", false, vec![lib_id]).await;
    assert!(
        !simp_on_trad_off.iter().any(|n| n == "龍珠改"),
        "enable_chinese_search=false must not match Traditional 龍珠改 with Simplified 龙珠改: {simp_on_trad_off:?}"
    );

    let pinyin_off = query_names("lzg", false, vec![lib_id]).await;
    assert!(
        pinyin_off.is_empty(),
        "enable_chinese_search=false must not leak pinyin lzg: {pinyin_off:?}"
    );

    let single_x_off = query_names("X", false, vec![lib_id]).await;
    assert_eq!(single_x_off, vec!["X"]);

    let single_m_off = query_names("M", false, vec![lib_id]).await;
    assert!(
        single_m_off.iter().any(|n| n == "M"),
        "expected M in single_m_off, got {single_m_off:?}"
    );

    let single_han_off = query_names("龙", false, vec![lib_id]).await;
    assert_eq!(single_han_off, vec!["龙"]);

    // Greek uppercase final-sigma parity under enable_chinese_search = false (Rust vs PG libc LOWER())
    let greek_movie_off = query_names(&format!("ΝΙΚΟΣ {suffix}"), false, vec![lib_id]).await;
    assert_eq!(greek_movie_off, vec![format!("ΝΙΚΟΣ {suffix}")]);

    let (greek_person_off, _) = emby_db::repo::people::people_page(
        &pool,
        &[lib_id],
        VisibilityPolicy::default(),
        None,
        Some(&greek_actor_name),
        false,
        false,
        false,
        false,
        0,
        20,
        false,
        None,
    )
    .await
    .unwrap();
    assert_eq!(greek_person_off.len(), 1);
    assert_eq!(greek_person_off[0].name, greek_actor_name);

    let raw_sql_off = query_names(&raw_movie_name, false, vec![lib_id]).await;
    assert_eq!(raw_sql_off, vec![raw_movie_name.clone()]);

    // 5. People search (`people.rs` + `taxonomy.rs`) under both modes
    let vis = VisibilityPolicy::default();
    for term in [
        format!("周星驰{suffix}"),
        trad_actor_name.clone(),
        "zxc".to_string(),
        raw_actor_name.clone(),
    ] {
        let (people_rows, _) = emby_db::repo::people::people_page(
            &pool,
            &[lib_id],
            vis,
            None,
            Some(&term),
            true,
            false,
            false,
            false,
            0,
            20,
            false,
            None,
        )
        .await
        .unwrap();
        let names: Vec<String> = people_rows.into_iter().map(|p| p.name).collect();
        let expected = if term == raw_actor_name {
            &raw_actor_name
        } else {
            &trad_actor_name
        };
        assert!(
            names.contains(expected),
            "people search (chinese=true) term={term:?} expected {expected:?}, got {names:?}"
        );
    }

    let (people_off_exact, _) = emby_db::repo::people::people_page(
        &pool,
        &[lib_id],
        vis,
        None,
        Some(&trad_actor_name),
        false,
        false,
        false,
        false,
        0,
        20,
        false,
        None,
    )
    .await
    .unwrap();
    assert_eq!(people_off_exact.len(), 1);
    assert_eq!(people_off_exact[0].name, trad_actor_name);

    let (people_off_pinyin, _) = emby_db::repo::people::people_page(
        &pool,
        &[lib_id],
        vis,
        None,
        Some("zxc"),
        false,
        false,
        false,
        false,
        0,
        20,
        false,
        None,
    )
    .await
    .unwrap();
    assert!(
        people_off_pinyin.is_empty(),
        "people search (chinese=false) must not leak pinyin"
    );

    let (people_off_simp, _) = emby_db::repo::people::people_page(
        &pool,
        &[lib_id],
        vis,
        None,
        Some(&format!("周星驰{suffix}")),
        false,
        false,
        false,
        false,
        0,
        20,
        false,
        None,
    )
    .await
    .unwrap();
    assert!(
        people_off_simp.is_empty(),
        "people search (chinese=false) must not cross-match Simplified onto Traditional"
    );

    // Taxonomy search returns the matching profile and the scoped count together.
    let lib_scope = [lib_id];
    let tax_scope = emby_db::repo::taxonomy::TaxonomyScope {
        visible_library_ids: &lib_scope,
        include_item_types: None,
        parent_id: None,
        recursive: true,
        policy: Default::default(),
        entity_scope: emby_db::repo::taxonomy::EntityScope::All,
    };
    let tax_on = tax_scope
        .list_person_page(
            &pool,
            &["Movie"],
            emby_db::repo::taxonomy::PersonPageQuery {
                search: Some("zxc"),
                enable_chinese_search: true,
                descending: false,
                by_date: false,
                favorite: None,
                start: 0,
                limit: 20,
                fields: Default::default(),
                ids: Default::default(),
            },
        )
        .await
        .unwrap();
    assert!(
        tax_on
            .items
            .iter()
            .any(|person| person.name == trad_actor_name),
        "taxonomy people search (chinese=true) should match pinyin zxc: {tax_on:?}"
    );
    let tax_off = tax_scope
        .list_person_page(
            &pool,
            &["Movie"],
            emby_db::repo::taxonomy::PersonPageQuery {
                search: Some("zxc"),
                enable_chinese_search: false,
                descending: false,
                by_date: false,
                favorite: None,
                start: 0,
                limit: 20,
                fields: Default::default(),
                ids: Default::default(),
            },
        )
        .await
        .unwrap();
    assert!(
        tax_off.items.is_empty() && tax_off.total_count == 0,
        "taxonomy people search (chinese=false) must not leak pinyin zxc: {tax_off:?}"
    );

    // Collections (`collections.rs`) parity
    let col_on =
        emby_db::repo::collections::list_filtered(&pool, Some(&format!("龙珠合集{suffix}")), true)
            .await
            .unwrap();
    assert!(col_on.iter().any(|c| c.name == col_name));
    let col_off_exact = emby_db::repo::collections::list_filtered(&pool, Some(&col_name), false)
        .await
        .unwrap();
    assert!(col_off_exact.iter().any(|c| c.name == col_name));
    let col_off_simp =
        emby_db::repo::collections::list_filtered(&pool, Some(&format!("龙珠合集{suffix}")), false)
            .await
            .unwrap();
    assert!(!col_off_simp.iter().any(|c| c.name == col_name));
    let raw_col_hits = emby_db::repo::collections::list_filtered(&pool, Some(&raw_col_name), false)
        .await
        .unwrap();
    assert!(raw_col_hits.iter().any(|c| c.name == raw_col_name));

    // Smoke-check HTTP /Users/{id}/Items?SearchTerm=
    let http_resp: serde_json::Value = app
        .get(&format!(
            "/Users/{admin_id}/Items?ParentId={lib_id}&Recursive=true&SearchTerm={path_only_token}"
        ))
        .header("X-Emby-Token", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(http_resp["Items"].as_array().unwrap().len(), 0);
}

// pg_prepared_statements is session-local. Keep the repository calls and SQL
// inspection on one connection, independent of the app's background work.
async fn search_query_pool_for(database_url: &str) -> sqlx::PgPool {
    sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(database_url)
        .await
        .unwrap()
}

async fn search_query_pool() -> sqlx::PgPool {
    search_query_pool_for(&test_database_url()).await
}

/// Give planner/EXPLAIN tests their own disposable migrated database so
/// `ANALYZE` and concurrent test writes never perturb `pg_statistic`.
async fn with_isolated_planner_db<F>(
    test: impl FnOnce(sqlx::PgPool, sqlx::PgPool) -> F + Send + 'static,
) where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let maintenance = test_pool().await;
    let name = format!("linlang_planner_{}_test", Uuid::new_v4().simple());
    let mut url = reqwest::Url::parse(&test_database_url()).unwrap();
    url.set_path(&name);
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&maintenance)
        .await
        .unwrap();

    let result = tokio::spawn(async move {
        let pool = emby_db::pool::create_pool(url.as_str(), 2).await.unwrap();
        emby_db::pool::run_migrations(&pool).await.unwrap();
        let capture = search_query_pool_for(url.as_str()).await;
        test(pool, capture).await;
    })
    .await;

    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE {name} WITH (FORCE)"
    )))
    .execute(&maintenance)
    .await
    .unwrap();
    if let Err(error) = result {
        std::panic::resume_unwind(error.into_panic());
    }
}

async fn clear_search_statements(pool: &sqlx::PgPool) {
    let mut conn = pool.acquire().await.unwrap();
    conn.clear_cached_statements().await.unwrap();
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn test_pg19_episode_scan_batch_sql_and_writes() {
    use emby_app::indexing::run_library_scan;
    use emby_db::repo::libraries;

    crate::common::with_isolated_app(|mut app, pool| async move {
        let dir = tempfile::tempdir().unwrap();
        let season = dir.path().join("Fable/Season 1");
        std::fs::create_dir_all(&season).unwrap();
        let episode = |number: usize| season.join(format!("Fable.S01E{number:03}.mkv"));
        let library = libraries::insert(&pool, "Fable", "tvshows", &json!([dir.path()]), &json!({}))
            .await
            .unwrap();

        // Only the scanner uses this session. Fixture writes and row checks use pool.
        const CAPACITY: usize = 256;
        app.state.db = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .test_before_acquire(false)
            .connect_lazy_with(pool.connect_options().as_ref().clone().statement_cache_capacity(CAPACITY));
        let indexer = app.state.indexer();
        let scan = async |episodes: usize, phase: &str| {
            clear_search_statements(&app.state.db).await;
            run_library_scan(&indexer, Some(library), None, true, false, None, None)
                .await
                .unwrap();
            let statements: Vec<(String, i64)> = sqlx::query_as(
                "SELECT statement, custom_plans + generic_plans FROM pg_prepared_statements
                 WHERE statement NOT LIKE '%pg_prepared_statements%'",
            )
            .persistent(false)
            .fetch_all(&app.state.db)
            .await
            .unwrap();
            assert!(statements.len() < CAPACITY, "statement eviction could hide SQL");
            let total: i64 = statements.iter().map(|(_, n)| n).sum();
            if phase == "add" && episodes == 256 && std::env::var_os("LINLANG_PRINT_QUERY_PLANS").is_some() {
                for (sql, calls) in &statements {
                    println!("PG19_SCAN_SQL calls={calls} {}", sql.split_whitespace().collect::<Vec<_>>().join(" "));
                }
            }
            let batches: i64 = statements.iter()
                .filter(|(sql, _)| sql.contains("content_revision") && sql.contains("media_streams") && sql.contains("ANY("))
                .map(|(_, n)| n)
                .sum();
            // One directory streams into recv_many(256). Its first read can be partial.
            let minimum = episodes.div_ceil(256) as i64;
            assert!((minimum..=minimum + 1).contains(&batches), "{phase} {episodes}: {statements:?}");
            println!("PG19_SCAN {phase} episodes={episodes} statements={total} path_batches={batches}");
            (total - batches, batches)
        };
        let snapshot = async || {
            sqlx::query_as::<_, (String, i64, String)>(
                "SELECT 'entity', id, xmin::text FROM media_entities WHERE library_id = $1
                 UNION ALL SELECT 'presentation', id, xmin::text FROM media_presentations WHERE library_id = $1
                 UNION ALL SELECT 'version', id, xmin::text FROM media_versions WHERE library_id = $1
                 ORDER BY 1, 2",
            )
            .bind(library)
            .fetch_all(&pool)
            .await
            .unwrap()
        };
        let mut baseline = None;
        let mut previous = 0;
        for count in [1, 256, 257] {
            for number in previous + 1..=count {
                std::fs::write(episode(number), b"old").unwrap();
            }
            let (added, batches) = scan(count, "add").await;
            let mut rows = snapshot().await;
            assert_eq!(rows.len(), 3 * (count + 2), "one series, one season and all episodes");
            let owners: Vec<(i32, String, i64)> = sqlx::query_as(
                "SELECT e.index_number, v.path, e.content_id
                   FROM media_entities e
                   JOIN media_versions v ON v.id=e.primary_version_id AND v.entity_id=e.id
                   JOIN media_presentations p ON p.id=v.presentation_id AND p.entity_id=e.id
                   JOIN media_entities season ON season.id=e.tv_parent_id AND season.type='Season'
                   JOIN media_entities series ON series.id=season.tv_parent_id AND series.type='Series'
                  WHERE e.library_id=$1 AND e.type='Episode' ORDER BY e.index_number",
            ).bind(library).fetch_all(&pool).await.unwrap();
            assert_eq!(owners.len(), count);
            let mut identities = std::collections::HashSet::new();
            for (i, (number, path, content)) in owners.into_iter().enumerate() {
                assert_eq!(number as usize, i + 1);
                assert_eq!(std::path::Path::new(&path), episode(i + 1));
                assert!(identities.insert(content), "episodes must not share playback state");
            }
            let (unchanged, _) = scan(count, "unchanged").await;
            assert_eq!(snapshot().await, rows);
            // Once the series and season exist, allow one smart-collection lookup
            // per changed scan and at most 15 statements per discovery batch.
            if previous > 0 {
                let new_files = (count - previous) as i64;
                let limit = unchanged + 1 + batches * 15;
                assert!(added <= limit, "{new_files} new episodes: {added} non-batch statements, limit {limit}");
            }
            previous = count;

            let path = episode(count);
            let version = async || {
                sqlx::query_as::<_, (i64, i64, i64)>(
                    "SELECT id, size, content_revision FROM media_versions WHERE library_id = $1 AND path = $2",
                )
                .bind(library)
                .bind(path.to_str().unwrap())
                .fetch_one(&pool)
                .await
                .unwrap()
            };
            let (id, size, revision) = version().await;
            assert_eq!(size, 3);
            std::fs::write(&path, b"replacement").unwrap();
            let (replaced, _) = scan(count, "replace").await;
            assert_eq!(version().await, (id, 11, revision + 1));
            let after = snapshot().await;
            let target = rows.iter().position(|(table, key, _)| table == "version" && *key == id).unwrap();
            assert_ne!(rows[target].2, after[target].2);
            rows[target].2.clone_from(&after[target].2);
            assert_eq!(after, rows, "only the replacement version can be rewritten");

            // All work except the path batches must cost the same as one episode.
            let calls = (unchanged, replaced);
            assert_eq!(calls, *baseline.get_or_insert(calls), "episodes={count}");
        }
    })
    .await;
}

fn catalog_search_query(library_id: i64, term: &str, chinese: bool, limit: i64) -> ItemQuery {
    ItemQuery {
        library_id: Some(library_id),
        item_type: Some("Movie".into()),
        name_contains: Some(term.into()),
        enable_chinese_search: chinese,
        collapse_media_versions: true,
        limit: Some(limit),
        ..Default::default()
    }
}

fn sorted_names(names: impl Iterator<Item = String>) -> Vec<String> {
    let mut names: Vec<_> = names.collect();
    names.sort_unstable();
    names
}

#[tokio::test]
#[ignore]
async fn test_pg19_short_search_across_repositories() {
    use emby_db::repo::{collections, libraries, people, taxonomy};

    let _app = TestApp::spawn().await;
    let pool = search_query_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let library_id = libraries::insert(
        &pool,
        &format!("ShortSearch_{suffix}"),
        "movies",
        &json!([format!("/tmp/short_search_{suffix}")]),
        &json!({}),
    )
    .await
    .unwrap();

    let mut collection_ids = Vec::new();
    for (i, name) in ["D", "D.", "谍影", "龙", "龍", "X"].into_iter().enumerate() {
        let key = format!("short-search-{suffix}-{i}");
        items::insert(
            &pool,
            &movie_insert(
                library_id,
                name,
                format!("/tmp/short_search_{suffix}/d.{i}.mkv"),
                json!([]),
                json!([{"Id": key, "Name": name, "Type": "Actor"}]),
            ),
        )
        .await
        .unwrap();
        collection_ids.push(collections::insert(&pool, name, None, false).await.unwrap());
    }

    // list_values supplies the unfiltered, library-scoped names. The searchable
    // people taxonomy applies the same search to individual profiles.
    let lib_ids = [library_id];
    let lib_tax_scope = taxonomy::TaxonomyScope {
        visible_library_ids: &lib_ids,
        include_item_types: None,
        parent_id: None,
        recursive: true,
        policy: Default::default(),
        entity_scope: taxonomy::EntityScope::All,
    };
    let mut values = lib_tax_scope
        .list_values(
            &pool,
            taxonomy::TaxonomyKind::People,
            &["Movie"],
            Default::default(),
        )
        .await
        .unwrap();
    values.sort_unstable();
    assert_eq!(values, vec!["D", "D.", "X", "谍影", "龍", "龙"]);

    for (term, chinese, expected, bigram_branches, catalog_unigram_branches) in [
        ("d", true, vec!["D", "D.", "谍影"], 0_usize, 0_usize),
        ("d.", true, vec!["D", "D.", "谍影"], 0, 0),
        ("Ｄ.", true, vec!["D", "D.", "谍影"], 0, 0),
        ("龙", true, vec!["龍", "龙"], 0, 1),
        ("龍", true, vec!["龍", "龙"], 0, 2),
        ("d", false, vec!["D", "D."], 0, 0),
        ("d.", false, vec!["D."], 1, 0),
        ("龙", false, vec!["龙"], 0, 1),
        ("龍", false, vec!["龍"], 0, 1),
        ("谍影", true, vec!["谍影"], 1, 0),
        ("谍.影", true, vec!["谍影"], 2, 0),
    ] {
        let case = format!("term={term:?} chinese={chinese}");
        clear_search_statements(&pool).await;

        // A full page verifies single-pass COUNT(*) OVER() (no second COUNT(*) query).
        let query = catalog_search_query(library_id, term, chinese, expected.len() as i64);
        let page = items::query_items(&pool, &query).await.unwrap();
        assert_eq!(page.total_count, expected.len() as i64, "items {case}");
        let names = sorted_names(page.items.into_iter().map(|row| row.name));
        assert_eq!(names, expected, "items {case}");

        let (rows, _) = people::people_page(
            &pool,
            &[library_id],
            VisibilityPolicy::default(),
            None,
            Some(term),
            chinese,
            false,
            false,
            false,
            0,
            20,
            false,
            None,
        )
        .await
        .unwrap();
        let names = sorted_names(rows.into_iter().map(|row| row.name));
        assert_eq!(names, expected, "people {case}");

        let filtered_values: Vec<_> = values
            .iter()
            .map(String::as_str)
            .filter(|&name| {
                if chinese {
                    emby_core::chinese::matches_chinese_search(&[Some(name)], term)
                } else {
                    name.to_lowercase().contains(&term.to_lowercase())
                }
            })
            .collect();
        assert_eq!(filtered_values, expected, "taxonomy list_values {case}");
        let rows = lib_tax_scope
            .list_person_page(
                &pool,
                &["Movie"],
                taxonomy::PersonPageQuery {
                    search: Some(term),
                    enable_chinese_search: chinese,
                    descending: false,
                    by_date: false,
                    favorite: None,
                    start: 0,
                    limit: 20,
                    fields: Default::default(),
                    ids: Default::default(),
                },
            )
            .await
            .unwrap();
        assert_eq!(rows.total_count, expected.len() as i64, "taxonomy {case}");
        let names = sorted_names(rows.items.into_iter().map(|row| row.name));
        assert_eq!(names, expected, "taxonomy {case}");

        let rows = collections::list_filtered(&pool, Some(term), chinese)
            .await
            .unwrap();
        let names = sorted_names(
            rows.into_iter()
                .filter(|row| collection_ids.contains(&row.id))
                .map(|row| row.name),
        );
        assert_eq!(names, expected, "collections {case}");

        let statements: Vec<String> = sqlx::query_scalar(
            "SELECT statement FROM pg_prepared_statements
             WHERE statement LIKE '%search_text%'
               AND statement NOT LIKE '%pg_prepared_statements%'",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(statements.len(), 4, "{case}: {statements:#?}");
        let mut items_sql_count = 0_usize;
        for sql in statements {
            let is_items_sql = sql.contains("\"media_entities\" AS \"media_items\"");
            // Each indexed branch calls the function on both the column and the term.
            assert_eq!(
                sql.matches("linlang_search_bigrams(").count(),
                2 * bigram_branches,
                "{case}: {sql}"
            );
            if is_items_sql {
                items_sql_count += 1;
                assert!(
                    sql.contains("COUNT(*) OVER()::BIGINT AS __linlang_total_count"),
                    "{case}: expected single-pass windowed count: {sql}"
                );
                assert_eq!(
                    sql.matches("linlang_search_cjk_unigrams(").count(),
                    2 * catalog_unigram_branches,
                    "{case}: {sql}"
                );
                if bigram_branches == 0 && catalog_unigram_branches == 0 {
                    assert!(!sql.contains("search_entity"), "{case}: {sql}");
                    assert!(
                        sql.contains("media_items.search_text <> ''"),
                        "{case}: {sql}"
                    );
                } else {
                    assert!(sql.contains("search_entity"), "{case}: {sql}");
                }
            } else {
                let person = sql.contains(r#""person"."search_text""#);
                assert_eq!(
                    sql.matches("linlang_search_cjk_unigrams(").count(),
                    if person {
                        2 * catalog_unigram_branches
                    } else {
                        0
                    },
                    "{case}: {sql}"
                );
                assert!(!sql.contains("search_entity"), "{case}: {sql}");
            }
        }
        assert_eq!(items_sql_count, 1, "{case}");
    }
}

#[tokio::test]
#[ignore]
async fn test_has_subtitles_trigger_sync_and_filter() {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let (admin_id, token, _) = app
        .create_and_login_user(&pool, &format!("sub_{suffix}"), true)
        .await;

    let lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("SubTriggerLib_{suffix}"),
        "movies",
        &json!([format!("/tmp/sub_trigger_{suffix}")]),
        &json!({}),
    )
    .await
    .unwrap();

    let movie_a = emby_db::repo::items::insert(
        &pool,
        &movie_insert(
            lib_id,
            "Movie With Sub",
            format!("/tmp/sub_trigger_{suffix}/a.mkv"),
            json!([
                {"Index": 0, "Type": "Video", "Codec": "hevc"},
                {"Index": 1, "Type": "Subtitle", "Codec": "srt", "Language": "chi"}
            ]),
            json!([]),
        ),
    )
    .await
    .unwrap();

    let movie_b = emby_db::repo::items::insert(
        &pool,
        &movie_insert(
            lib_id,
            "Movie Without Sub",
            format!("/tmp/sub_trigger_{suffix}/b.mkv"),
            json!([{"Index": 0, "Type": "Video", "Codec": "hevc"}]),
            json!([]),
        ),
    )
    .await
    .unwrap();

    let fetch_ids = |has_sub: bool| {
        let client = app.client.clone();
        let url = format!(
            "{}/Users/{admin_id}/Items?ParentId={lib_id}&Recursive=true&IncludeItemTypes=Movie&HasSubtitles={has_sub}",
            app.base_url
        );
        let token = token.clone();
        async move {
            let body: serde_json::Value = client
                .get(&url)
                .header("X-Emby-Token", &token)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let mut ids: Vec<String> = body["Items"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|i| i["Id"].as_str().map(str::to_string))
                .collect();
            ids.sort();
            ids
        }
    };

    let mut both = vec![movie_a.to_string(), movie_b.to_string()];
    both.sort();

    // 1. Initial insert state
    assert_eq!(fetch_ids(true).await, vec![movie_a.to_string()]);
    assert_eq!(fetch_ids(false).await, vec![movie_b.to_string()]);

    // 2. persist_probed_media adds subtitle to B -> false -> true
    let observed_b = emby_db::repo::items::get_by_id(&pool, movie_b)
        .await
        .unwrap()
        .unwrap();
    emby_db::repo::items::persist_probed_media(
        &pool,
        &observed_b,
        &emby_core::media_info::ProbedMediaFields {
            media_sources: json!([]),
            media_streams: json!([
                {"Index": 0, "Type": "Video", "Codec": "hevc"},
                {"Index": 1, "Type": "Subtitle", "Codec": "ass", "Language": "eng"}
            ]),
            video_codec: Some("hevc".into()),
            audio_codec: None,
            width: Some(1920),
            height: Some(1080),
            frame_rate: None,
            container: Some("mkv".into()),
            size: Some(2048),
            bitrate: None,
            run_time_ticks: Some(72_000_000_000),
            has_av_stream: true,
        },
    )
    .await
    .unwrap();
    assert_eq!(fetch_ids(true).await, both);
    assert!(fetch_ids(false).await.is_empty());

    // 3. edit_media_streams removes subtitle from A -> true -> false
    let observed = emby_db::repo::items::get_by_id(&pool, movie_a)
        .await
        .unwrap()
        .unwrap();
    emby_db::repo::items::edit_media_streams(&pool, &observed, |streams| -> emby_db::DbResult<_> {
        streams.retain(|s| s.get("Type").and_then(|v| v.as_str()) != Some("Subtitle"));
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(fetch_ids(true).await, vec![movie_b.to_string()]);
    assert_eq!(fetch_ids(false).await, vec![movie_a.to_string()]);

    // 4. replace_media_content clears streams on B -> true -> false
    emby_db::repo::items::replace_media_content(&pool, movie_b, None)
        .await
        .unwrap();
    assert!(fetch_ids(true).await.is_empty());
    assert_eq!(fetch_ids(false).await, both);

    // A malformed document must be rejected without damaging the generated flag.
    let error = sqlx::query("UPDATE media_versions SET media_streams = '{}'::jsonb WHERE id = $1")
        .bind(movie_a)
        .execute(&pool)
        .await
        .unwrap_err();
    assert_eq!(
        error.as_database_error().and_then(|e| e.code()).as_deref(),
        Some("23514")
    );
    let flag: bool = sqlx::query_scalar("SELECT has_subtitles FROM media_versions WHERE id = $1")
        .bind(movie_a)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(!flag);
}

// Capture the actual count query from query_items, then plan it in the
// transaction containing the planner test's analyzed catalog.
async fn assert_catalog_search_plans(
    pool: &sqlx::PgPool,
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    library_id: i64,
) {
    for (term, binds) in [
        ("d", vec!["%d%"]),
        ("d.", vec!["%d.%", "%d%"]),
        ("谍影", vec!["谍影", "%谍影%"]),
    ] {
        clear_search_statements(pool).await;
        let query = catalog_search_query(library_id, term, true, 0);
        items::query_items(pool, &query).await.unwrap();
        let sql: String = sqlx::query_scalar(
            "SELECT statement FROM pg_prepared_statements
             WHERE statement LIKE 'SELECT COUNT(*) FROM \"media_entities\" AS \"media_items\" %'",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        let explain_sql = sqlx::AssertSqlSafe(format!("EXPLAIN {sql}"));
        let mut explain = sqlx::query_scalar::<_, String>(explain_sql).bind(library_id);
        for value in binds {
            explain = explain.bind(value);
        }
        let plan = explain.fetch_all(&mut **tx).await.unwrap().join("\n");
        if term == "谍影" {
            assert!(
                plan.contains("media_entities_catalog_chinese_search_bigram_idx")
                    || plan.contains("media_entities_chinese_search_bigram_idx"),
                "expected GIN for {term:?}, got:\n{plan}"
            );
        } else {
            assert!(
                !plan.contains("linlang_search_bigrams") && !plan.contains("search_entity"),
                "expected direct LIKE for {term:?}, got:\n{plan}"
            );
        }
    }
}

#[tokio::test]
#[ignore]
async fn test_pg19_planner_uses_pruned_partial_indexes() {
    with_isolated_planner_db(|pool, capture| async move {
    let suffix = Uuid::new_v4().simple().to_string();

    // 1. Structural schema assertions via pg_indexes
    // Only the cross-library reference check needs a GIN index. Reject
    // indexing whole stream documents or including rows with no path.
    let version_gin: Vec<(String, String)> = sqlx::query_as(
        "SELECT indexname::text, indexdef FROM pg_indexes
         WHERE schemaname = 'public' AND tablename = 'media_versions' AND indexdef ILIKE '%USING gin%'",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(version_gin.len(), 1, "{version_gin:?}");
    let (name, def) = &version_gin[0];
    assert_eq!(name, "media_versions_stream_paths_idx");
    assert!(def.contains("USING gin (jsonb_path_query_array(media_streams, 'strict $[*]"), "{def}");
    assert!(def.contains(r#"WHERE (media_streams @? '$[*]."Path"'::jsonpath)"#), "{def}");

    for dropped in [
        "media_entities_studios_idx",
        "media_entities_search_bigram_idx",
        "media_entities_catalog_search_bigram_idx",
        "media_entities_parent_sort_name_idx",
        "media_entities_series_presentation_idx",
        "people_name_bigram_idx",
        "media_versions_streams_idx",
        "media_versions_path_bigram_idx",
        "media_versions_non_episode_path_bigram_idx",
        "person_credits_library_identity_idx",
        "person_credits_library_name_idx",
    ] {
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = 'public' AND indexname = $1)",
        )
        .bind(dropped)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(!exists, "dropped index {dropped} must not exist in schema");
    }

    let emby_import_exists: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = 'public' AND indexname = 'media_entities_emby_import_idx')",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(
        emby_import_exists,
        "media_entities_emby_import_idx must be preserved"
    );

    // Seed rows + ANALYZE so planner statistics exist
    let lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("PlanIdxLib_{suffix}"),
        "movies",
        &json!([format!("/tmp/plan_idx_{suffix}")]),
        &json!({}),
    )
    .await
    .unwrap();
    let movie_id = emby_db::repo::items::insert(
        &pool,
        &movie_insert(
            lib_id,
            "Planner Test Movie",
            format!("/tmp/plan_idx_{suffix}/m.mkv"),
            json!([{"Index": 0, "Type": "Subtitle", "Codec": "srt"}]),
            json!([{"Id": format!("tmdb:plan-{suffix}"), "Name": "Planner Actor", "Type": "Actor"}]),
        ),
    )
    .await
    .unwrap();
    sqlx::query("ANALYZE media_entities, media_versions, people")
        .execute(&pool)
        .await
        .unwrap();

    // 2. Assert PG19 planner naturally selects each retained & partialized index
    //    (seed 500 non-matching filler rows inside a rolled-back transaction so
    //    selectivity mirrors real libraries rather than a 60-row table).
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(
        r#"WITH c AS (
             INSERT INTO content_identities(type) SELECT 'Movie' FROM generate_series(1,2000) RETURNING id
           ), filler AS (
               SELECT id AS cid,
                   nextval(pg_get_serial_sequence('public.media_entities', 'id')) AS eid,
                   nextval(pg_get_serial_sequence('public.media_presentations', 'id')) AS pid,
                   nextval('public.emby_public_media_id_seq') AS vid,
                   row_number() OVER () AS i
               FROM c
           ),
           ins_e AS (
               INSERT INTO media_entities (content_id,id, library_id, name, type, is_folder, genres, tags, search_text)
               SELECT cid,eid, $1, 'Filler Unrelated ' || i, 'Movie', FALSE, '["Documentary"]'::jsonb, '[]'::jsonb, 'filler unrelated ' || i
               FROM filler
           ),
           ins_p AS (
               INSERT INTO media_presentations (id, entity_id, library_id)
               SELECT pid, eid, $1 FROM filler
           )
           INSERT INTO media_versions (id, entity_id, presentation_id, library_id, path)
           SELECT vid, eid, pid, $1, '/tmp/filler_' || $2 || '_' || i || '.mkv'
           FROM filler"#,
    )
    .bind(lib_id)
    .bind(&suffix)
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query(
        r#"INSERT INTO people (identity_key, name, search_text)
           SELECT 'filler:' || $1 || ':' || i, 'Filler Person ' || i, 'filler person ' || i
           FROM generate_series(1, 300) AS g(i)"#,
    )
    .bind(&suffix)
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query("ANALYZE media_entities, media_versions, people")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("SET LOCAL enable_seqscan = off")
        .execute(&mut *tx)
        .await
        .unwrap();

    assert_catalog_search_plans(&capture, &mut tx, lib_id).await;

    // Catalog search (both chinese=true and chinese=false shapes use catalog partial GIN)
    let p_cat_on = explain_plan(
        &mut tx,
        "SELECT id FROM media_entities search_entity \
         WHERE search_entity.type IN ('Movie', 'Series') \
           AND search_entity.primary_version_id IS NOT NULL \
           AND search_entity.search_text <> '' \
           AND linlang_search_bigrams(search_entity.search_text) @> linlang_search_bigrams('planner')",
    )
    .await;
    assert!(
        p_cat_on.contains("media_entities_catalog_chinese_search_bigram_idx"),
        "expected catalog partial GIN, got:\n{p_cat_on}"
    );

    // Global search uses full search_text GIN
    let p_global = explain_plan(
        &mut tx,
        "SELECT id FROM media_entities search_entity \
         WHERE search_entity.search_text <> '' \
           AND linlang_search_bigrams(search_entity.search_text) @> linlang_search_bigrams('planner')",
    )
    .await;
    assert!(
        p_global.contains("media_entities_chinese_search_bigram_idx"),
        "expected global search_text GIN, got:\n{p_global}"
    );

    // People search uses people_chinese_search_bigram_idx
    let p_people = explain_plan(
        &mut tx,
        "SELECT id FROM people person \
         WHERE person.search_text <> '' \
           AND linlang_search_bigrams(person.search_text) @> linlang_search_bigrams('planner')",
    )
    .await;
    assert!(
        p_people.contains("people_chinese_search_bigram_idx"),
        "expected people_chinese_search_bigram_idx, got:\n{p_people}"
    );

    // get_similar_items partial genres GIN under forced generic prepared plan
    sqlx::query("SET LOCAL plan_cache_mode = force_generic_plan")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query(
        "PREPARE similar_genres_plan(text, text[]) AS \
         SELECT id FROM media_entities media_items \
         WHERE media_items.type = $1 \
           AND media_items.type = ANY(ARRAY['Movie'::text, 'Series'::text]) \
           AND jsonb_typeof(media_items.genres) = 'array' \
           AND media_items.genres <> '[]'::jsonb \
           AND media_items.genres ?| $2",
    )
    .execute(&mut *tx)
    .await
    .unwrap();
    let p_genres = explain_plan(
        &mut tx,
        "EXECUTE similar_genres_plan('Movie', ARRAY['Sci-Fi']::text[])",
    )
    .await;
    sqlx::query("DEALLOCATE similar_genres_plan")
        .execute(&mut *tx)
        .await
        .unwrap();
    assert!(
        p_genres.contains("media_entities_genres_idx"),
        "expected partial media_entities_genres_idx under generic plan, got:\n{p_genres}"
    );

    // Positive tags filter + shared inclusive policy_filter_sql use partial
    // media_entities_normalized_tags_idx under forced generic prepared plan
    sqlx::query(
        "PREPARE inclusive_policy_tags_plan(bigint, text[], boolean) AS \
         SELECT id FROM media_entities media_items \
         WHERE media_items.library_id = $1 \
           AND ($3::boolean \
                AND jsonb_typeof(media_items.tags) = 'array' \
                AND media_items.tags <> '[]'::jsonb \
                AND linlang_normalized_text_array(media_items.tags) ?| $2)",
    )
    .execute(&mut *tx)
    .await
    .unwrap();
    let p_tags = explain_plan(
        &mut tx,
        &format!("EXECUTE inclusive_policy_tags_plan({lib_id}, ARRAY['classic']::text[], TRUE)"),
    )
    .await;
    sqlx::query("DEALLOCATE inclusive_policy_tags_plan")
        .execute(&mut *tx)
        .await
        .unwrap();
    assert!(
        p_tags.contains("media_entities_normalized_tags_idx"),
        "expected partial media_entities_normalized_tags_idx under generic plan, got:\n{p_tags}"
    );

    // Keep the minimal join as a baseline for the full page query below.
    sqlx::query(
        "PREPARE has_sub_plan(bigint) AS \
         SELECT version.id, media_items.name \
         FROM media_versions version \
         JOIN media_entities media_items ON media_items.id = version.entity_id \
         WHERE media_items.library_id = $1 \
           AND media_items.type = 'Movie' \
           AND version.has_subtitles = TRUE",
    )
    .execute(&mut *tx)
    .await
    .unwrap();
    let p_subs = explain_plan(&mut tx, &format!("EXECUTE has_sub_plan({lib_id})")).await;
    sqlx::query("DEALLOCATE has_sub_plan")
        .execute(&mut *tx)
        .await
        .unwrap();
    assert!(
        p_subs.contains("media_versions_subtitles_idx"),
        "expected partial media_versions_subtitles_idx under generic prepared plan, got:\n{p_subs}"
    );

    // Replay the actual production page with the original parameter placeholders.
    use sqlx::Row;
    clear_search_statements(&capture).await;
    let query = ItemQuery {
        library_id: Some(lib_id),
        item_type: Some("Movie".into()),
        has_subtitles: Some(true),
        skip_total_count: true,
        limit: Some(20),
        ..Default::default()
    };
    let result = items::query_items(&capture, &query).await.unwrap();
    assert_eq!(result.items.len(), 1);
    assert_eq!(result.items[0].id, movie_id);
    let statements: Vec<String> = sqlx::query_scalar(
        "SELECT statement FROM pg_prepared_statements
         WHERE statement LIKE '%media_versions%' AND statement NOT LIKE '%pg_prepared_statements%'",
    )
    .fetch_all(&capture)
    .await
    .unwrap();
    assert_eq!(statements.len(), 1, "{statements:#?}");
    let sql = &statements[0];
    assert!(sql.contains("\"version\".\"has_subtitles\" = TRUE"), "{sql}");
    let plan = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "EXPLAIN (GENERIC_PLAN, COSTS OFF) {sql}"
    )))
    .fetch_all(&mut *tx)
    .await
    .unwrap()
    .iter()
    .map(|row| row.get::<&str, _>(0))
    .collect::<Vec<_>>()
    .join("\n");
    assert!(
        plan.contains("media_versions_subtitles_idx"),
        "expected subtitle index for query_items under a generic plan:\n{sql}\n{plan}"
    );
    // Also verify the index key leads with entity_id (not library_id) so cross-library
    // and entity-joined queries never skip-scan library_id.
    let sub_idx_def: String = sqlx::query_scalar(
        "SELECT indexdef FROM pg_indexes WHERE schemaname = 'public' AND indexname = 'media_versions_subtitles_idx'",
    )
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    assert!(
        sub_idx_def.contains("USING btree (entity_id, id)"),
        "media_versions_subtitles_idx must lead with (entity_id, id), got: {sub_idx_def}"
    );

    // Verify counts.rs inclusive tag query matches the partial tags GIN index
    let p_counts_tags = explain_plan(
        &mut tx,
        &format!(
            "SELECT mi.type, COUNT(*) FROM media_entities mi \
             WHERE mi.library_id = {lib_id} \
               AND jsonb_typeof(mi.tags) = 'array' \
               AND mi.tags <> '[]'::jsonb \
               AND linlang_normalized_text_array(mi.tags) ?| ARRAY['classic']::text[] \
             GROUP BY mi.type"
        ),
    )
    .await;
    assert!(
        p_counts_tags.contains("media_entities_normalized_tags_idx"),
        "expected partial media_entities_normalized_tags_idx for counts.rs inclusive tags, got:\n{p_counts_tags}"
    );

    tx.rollback().await.unwrap();
    })
    .await;
}

// Give each fixture item a representative version.
async fn add_plan_versions(tx: &mut sqlx::Transaction<'_, sqlx::Postgres>, libraries: &[i64]) {
    sqlx::query(
        r#"WITH added AS (
               INSERT INTO media_presentations (entity_id, library_id)
               SELECT id, library_id FROM media_entities
               WHERE library_id = ANY($1) AND primary_version_id IS NULL
               RETURNING id, entity_id, library_id
           )
           INSERT INTO media_versions (entity_id, presentation_id, library_id, is_synthetic, path)
           SELECT e.id, p.id, e.library_id, e.is_folder,
                  CASE WHEN NOT e.is_folder THEN '/tmp/plan/' || e.id || '.mkv' END
           FROM added p JOIN media_entities e ON e.id = p.entity_id"#,
    )
    .bind(libraries)
    .execute(&mut **tx)
    .await
    .unwrap();
}

async fn seed_core_plan_media(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    libraries: &[i64; 3],
    prefix: &str,
) {
    let [movies, archive, tv] = *libraries;
    // The catalog sample had a synopsis on roughly four titles out of five,
    // averaging 403 bytes when present. Keep both populated and missing rows
    // so the projection and the relative cost of heap reads are realistic.
    sqlx::query(
        "INSERT INTO people(identity_key,name)
        SELECT $1::text||i, CASE WHEN i=1025 THEN '周演员' ELSE 'Actor '||i END
        FROM generate_series(1,2000) g(i)",
    )
    .bind(prefix)
    .execute(&mut **tx)
    .await
    .unwrap();
    sqlx::query(
        "WITH c AS (
             INSERT INTO content_identities(type) SELECT 'Movie' FROM generate_series(1,4000) RETURNING id
         ), numbered AS (
             SELECT id, row_number() OVER () AS i FROM c
         ), movies AS (
             INSERT INTO media_entities (library_id,type,name,sort_name,date_created,content_id,overview)
             SELECT CASE WHEN i%2=0 THEN $1::bigint ELSE $2::bigint END,'Movie','Movie '||i,
                    'movie '||i, now()-i*interval '1 hour',id,
                    CASE WHEN i%5<>0 THEN repeat('Film synopsis. ', 27) END
             FROM numbered RETURNING id,name
         )
         INSERT INTO person_credits (entity_id,ordinal,person_id,credited_name,person_type)
         SELECT m.id,0,p.id,p.name,'Actor' FROM movies m JOIN people p
           ON p.identity_key=$3::text||((split_part(m.name,' ',2)::int+1)/2)",
    ).bind(movies).bind(archive).bind(prefix).execute(&mut **tx).await.unwrap();
    sqlx::query(
        "WITH c AS (
            INSERT INTO content_identities(type) SELECT 'Series' FROM generate_series(1,100) RETURNING id
         ) INSERT INTO media_entities (library_id,type,name,is_folder,content_id)
           SELECT $1,'Series','Show '||id,TRUE,id FROM c",
    ).bind(tv).execute(&mut **tx).await.unwrap();
    for (kind, parent, n) in [("Season", "Series", 2), ("Episode", "Season", 10)] {
        sqlx::query(
            "WITH children AS MATERIALIZED (
                 SELECT e.id, e.name, i, row_number() OVER () AS k
                   FROM media_entities e CROSS JOIN generate_series(1,
                     CASE WHEN e.type='Season' AND e.index_number=2
                          THEN 1 + (e.id % 67)::int ELSE $3 END) AS g(i)
                  WHERE e.library_id=$1 AND e.type=$2
             ), c AS (
                 INSERT INTO content_identities(type) SELECT $4 FROM children RETURNING id
             )
             INSERT INTO media_entities (library_id, type, name, is_folder, tv_parent_id,tv_parent_type,index_number,date_created,content_id,overview)
             SELECT $1,$4,x.name||' '||$4||' '||x.i,($4='Season'),x.id,$2,x.i,now()-x.k*interval '1 minute',y.id,
                    CASE WHEN x.k%5<>0 THEN repeat('Episode synopsis. ', 22) END
             FROM children x JOIN (SELECT id,row_number() OVER () AS k FROM c) y USING (k)",
        ).bind(tv).bind(parent).bind(n).bind(kind).execute(&mut **tx).await.unwrap();
    }
    sqlx::query(
        r#"UPDATE media_entities SET genres = '["Drama"]', studios = '[{"Name":"Studio"}]'
           WHERE library_id = $1 AND name = 'Movie 2'"#,
    )
    .bind(movies)
    .execute(&mut **tx)
    .await
    .unwrap();
    add_plan_versions(tx, libraries).await;
}

async fn seed_plan_history(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    movies: i64,
    prefix: &str,
) -> Vec<Uuid> {
    let users: Vec<Uuid> = sqlx::query_scalar(
        "INSERT INTO users (name, password_hash)
         SELECT $1::text || i, '' FROM generate_series(1, 64) AS g(i) RETURNING id",
    )
    .bind(prefix)
    .fetch_all(&mut **tx)
    .await
    .unwrap();
    // Only 24 of each user's 160 entries are visible, unfinished movies.
    sqlx::query(
        r#"WITH history AS (
               SELECT content_id, row_number() OVER (ORDER BY id) AS n
               FROM media_entities WHERE library_id = $2 ORDER BY id LIMIT 160
           )
           INSERT INTO user_item_data
               (user_id, content_id, last_played_date, playback_position_ticks,
                played, hide_from_resume)
           SELECT u.id, h.content_id, now() - h.n * interval '1 hour',
                  CASE WHEN h.n <= 28 THEN 1200000000 ELSE 0 END, h.n > 28, h.n <= 4
           FROM unnest($1::uuid[]) AS u(id) CROSS JOIN history h"#,
    )
    .bind(&users)
    .bind(movies)
    .execute(&mut **tx)
    .await
    .unwrap();
    users
}

async fn captured_page_sql(capture: &sqlx::PgPool, case: &str) -> String {
    let mut statements: Vec<String> = sqlx::query_scalar(
        "SELECT statement FROM pg_prepared_statements
         WHERE (statement LIKE '%media_entities%' OR statement LIKE '%person_credits%' OR statement LIKE '%catalog_entries%')
           AND statement NOT LIKE '%pg_prepared_statements%'",
    )
    .fetch_all(capture)
    .await
    .unwrap();
    assert_eq!(statements.len(), 1, "{case} SQL {statements:#?}");
    statements.remove(0)
}

fn assert_latest_episode_reads(sql: &str, plan: &serde_json::Value, max_parents: i64) {
    let mut pending = vec![&plan[0]["Plan"]];
    let mut probes = 0.0;
    let mut found_episode = false;
    while let Some(node) = pending.pop() {
        if node["Alias"] == "ep" && node["Relation Name"] == "media_entities" {
            assert_eq!(
                node["Index Name"], "media_entities_episode_parent_created_idx",
                "{plan:#}"
            );
            let loops = node["Actual Loops"].as_f64().unwrap();
            let rows = node["Actual Rows"].as_f64().unwrap()
                + node["Rows Removed by Filter"].as_f64().unwrap_or(0.0);
            // PG reports averages per loop. An empty series with all episodes
            // under seasons still needs one probe for directly linked episodes.
            assert!(
                rows <= 1.0,
                "more than one episode read per parent\n{sql}\n{plan:#}"
            );
            probes += loops;
            found_episode |= loops > 0.0 && rows > 0.0;
        }
        if let Some(children) = node["Plans"].as_array() {
            pending.extend(children);
        }
    }
    assert!(
        found_episode && probes <= max_parents as f64,
        "expected at most {max_parents} indexed parent probes, got {probes}\n{sql}\n{plan:#}"
    );
}

fn assert_core_page_plan(
    case: &str,
    plan: &serde_json::Value,
    rows: usize,
    indexes: &[String],
    required: &[&[&str]],
) {
    let root = &plan[0]["Plan"];
    assert_eq!(
        root["Actual Rows"].as_f64(),
        Some(rows as f64),
        "{case} returned an unexpected page\n{plan:#}"
    );
    // Walk the entire page, including the projection joins and both arms of
    // bitmap ORs. Bitmap Index Scan nodes carry the index but no relation name.
    let mut pending = vec![(root, None)];
    let mut used = Vec::new();
    while let Some((node, parent_alias)) = pending.pop() {
        let alias = node["Alias"].as_str().or(parent_alias);
        if node["Node Type"] == "Seq Scan" {
            assert!(
                !matches!(
                    node["Relation Name"].as_str(),
                    Some("media_entities" | "media_versions" | "user_item_data" | "person_credits")
                ),
                "{case} scanned a base table\n{plan:#}"
            );
        }
        if matches!(
            case,
            "Played movies and shows" | "Unplayed movies and shows"
        ) && node["Relation Name"] == "media_entities"
            && node["Alias"] == "folder"
        {
            assert!(
                node["Actual Loops"].as_f64().unwrap() <= 2.0,
                "{case} should only visit shows with played episodes: {node:#}"
            );
        }
        let mixed = matches!(
            case,
            "Mixed movie and person page" | "Mixed movie and person pinyin page"
        );
        if (mixed || matches!(case, "Movie page" | "Movie pinyin page"))
            && matches!(
                node["Index Name"].as_str(),
                Some(
                    "media_entities_library_type_sort_name_idx" | "media_entities_pinyin_sort_idx"
                )
            )
        {
            // The mixed fixture skips one page. An incremental sort can
            // inspect the next unique title to end its last group.
            let prefix = if mixed { rows * 2 } else { rows };
            assert!(
                node["Actual Rows"].as_f64().unwrap() <= (prefix + 1) as f64,
                "{case} read beyond its candidate prefix: {node:#}"
            );
        }
        if mixed {
            // Every fixture profile is visible. This page skips one page and
            // returns one, so at most two pages need a credit existence probe.
            let bound = match node["Index Name"].as_str() {
                Some("credits_by_person") => Some(rows * 2),
                Some("people_pkey") => Some(rows),
                _ => None,
            };
            if let Some(bound) = bound {
                assert!(
                    node["Actual Loops"].as_f64().unwrap() <= bound as f64,
                    "{case} exceeded {bound} probes: {node:#}"
                );
            }
        }
        // The DatePlayed sort join cannot stand in for the resumable filter.
        if let Some(index) = node["Index Name"].as_str()
            && node["Actual Loops"].as_f64().is_some_and(|n| n > 0.0)
            && alias != Some("sort_user_data")
        {
            if index == "credits_by_person" {
                let cond = node["Index Cond"].as_str().unwrap_or_default();
                assert!(
                    cond.contains("person_id"),
                    "{case} expected credits indexed by person ID\n{plan:#}"
                );
            }
            used.push(index);
        }
        if let Some(children) = node["Plans"].as_array() {
            pending.extend(children.iter().map(|child| (child, alias)));
        }
    }
    for &choices in required {
        for &name in choices {
            assert!(
                indexes.iter().any(|index| index == name),
                "{case} expected a public index named {name}"
            );
        }
        assert!(
            choices.iter().any(|name| used.contains(name)),
            "{case} expected one of {choices:?}\n{plan:#}"
        );
    }
}

// The two covering passes need a populated visibility map. Commit only in
// the disposable planner database, then let VACUUM set visibility bits.
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn test_pg19_catalog_count_and_movie_people_plans() {
    use emby_db::repo::taxonomy;
    use sqlx::Executor;

    with_isolated_planner_db(|pool, capture| async move {
        let mut tx = pool.begin().await.unwrap();
        let mut libraries = [0_i64; 3];
        for (id, kind) in libraries.iter_mut().zip(["movies", "movies", "tvshows"]) {
            *id = sqlx::query_scalar(
                "INSERT INTO libraries (name, type) VALUES ($1, $2) RETURNING id",
            )
            .bind(Uuid::new_v4().to_string())
            .bind(kind)
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        }
        seed_core_plan_media(&mut tx, &libraries, "count-plan-").await;
        // The stub versions in the TV paging test contain little more than
        // a path. Counts must avoid fetching stream metadata and biographies.
        sqlx::query(
            r#"UPDATE media_versions SET media_streams = '[
                {"Type":"Video","Index":0,"Codec":"h264","Width":1920,"Height":1080},
                {"Type":"Audio","Index":1,"Codec":"aac","Channels":2,"Language":"eng"}
            ]' WHERE NOT is_synthetic"#,
        )
        .execute(&mut *tx)
        .await
        .unwrap();
        sqlx::query("UPDATE people SET overview = repeat('biography ', 60)")
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        pool.execute("VACUUM (ANALYZE) media_entities, media_versions, people, person_credits")
            .await
            .unwrap();
        let visible = vec![libraries[0], libraries[2]];
        let episodes: i64 =
            sqlx::query_scalar("SELECT count(*) FROM media_entities WHERE type='Episode'")
                .fetch_one(&pool)
                .await
                .unwrap();
        let totals = items::count_by_type_for_user_in_libraries_with_policy(
            &capture,
            None,
            Some(&visible),
            None,
            None,
            Default::default(),
        )
        .await
        .unwrap()
        .into_iter()
        .collect::<std::collections::HashMap<_, _>>();
        assert_eq!(totals.len(), 3);
        assert_eq!(totals["Movie"], 2000);
        assert_eq!(totals["Series"], 100);
        assert_eq!(totals["Episode"], episodes);
        let explain = |sql: &str| {
            sqlx::AssertSqlSafe(format!(
                "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, FORMAT JSON) {sql}"
            ))
        };
        let sql = captured_page_sql(&capture, "Catalog counts").await;
        let counts: serde_json::Value = sqlx::query_scalar(explain(&sql))
            .bind("Movie")
            .bind("Episode")
            .bind(false)
            .bind("Series")
            .bind("BoxSet")
            .bind("MusicAlbum")
            .bind("MusicArtist")
            .bind(&visible)
            .fetch_one(&pool)
            .await
            .unwrap();
        crate::common::report_query_plan("Catalog counts", &sql, &counts);
        assert_eq!(counts[0]["Plan"]["Actual Rows"].as_f64(), Some(3.0));
        clear_search_statements(&capture).await;
        let movie_types = ["mOvIE".to_owned()];
        let page = taxonomy::TaxonomyScope {
            visible_library_ids: &visible,
            include_item_types: Some(&movie_types),
            parent_id: None,
            recursive: true,
            policy: Default::default(),
            entity_scope: taxonomy::EntityScope::All,
        }
        .list_person_page(
            &capture,
            &["Movie", "Series", "Episode"],
            taxonomy::PersonPageQuery {
                search: None,
                enable_chinese_search: false,
                descending: false,
                by_date: false,
                favorite: None,
                start: 0,
                limit: 50,
                fields: Default::default(),
                ids: Default::default(),
            },
        )
        .await
        .unwrap();
        assert_eq!((page.items.len(), page.total_count), (50, 2000));
        let sql = captured_page_sql(&capture, "Movie Persons").await;
        let people: serde_json::Value = sqlx::query_scalar(explain(&sql))
            .bind(&visible)
            .bind(vec!["Movie"])
            .bind(0_i64)
            .bind(50_i64)
            .fetch_one(&pool)
            .await
            .unwrap();
        crate::common::report_query_plan("Movie Persons", &sql, &people);
        assert_eq!(people[0]["Plan"]["Actual Rows"].as_f64(), Some(50.0));
        for (plan, relations) in [
            (&counts, &["media_entities", "media_versions"][..]),
            (&people, &["media_entities", "person_credits"][..]),
        ] {
            let mut nodes = vec![&plan[0]["Plan"]];
            let mut scanned = Vec::new();
            while let Some(node) = nodes.pop() {
                if let Some(name) = node["Relation Name"].as_str()
                    && relations.contains(&name)
                    && node["Actual Loops"].as_f64().is_some_and(|v| v > 0.0)
                {
                    assert_ne!(node["Node Type"], "Seq Scan", "{name}: {plan:#}");
                    scanned.push(name);
                }
                if let Some(children) = node["Plans"].as_array() {
                    nodes.extend(children);
                }
            }
            for name in relations {
                assert_eq!(
                    scanned.iter().filter(|n| *n == name).count(),
                    1,
                    "{name}: {plan:#}"
                );
            }
        }
    })
    .await;
}

#[tokio::test]
#[ignore]
async fn test_pg19_core_home_and_credits_explain_plans() {
    use emby_db::repo::{people, playstate, taxonomy};
    use sqlx::{Executor, Row};

    with_isolated_planner_db(|pool, capture| async move {
    let mut tx = pool.begin().await.unwrap();
    let prefix = format!("core-plan-{}-", Uuid::new_v4().simple());
    let mut libraries = [0_i64; 3];
    for (id, (name, kind)) in libraries.iter_mut().zip([
        ("Movies", "movies"),
        ("Archive", "movies"),
        ("Shows", "tvshows"),
    ]) {
        *id = sqlx::query_scalar("INSERT INTO libraries (name, type) VALUES ($1, $2) RETURNING id")
            .bind(format!("{prefix}{name}"))
            .bind(kind)
            .fetch_one(&mut *tx)
            .await
            .unwrap();
    }
    let [movies, _, tv] = libraries;
    seed_core_plan_media(&mut tx, &libraries, &prefix).await;
    let users = seed_plan_history(&mut tx, movies, &prefix).await;
    let user = users[0];
    let visible = vec![movies, tv];
    let (series, season): (i64, i64) = sqlx::query_as(
        "SELECT series_id, primary_version_id FROM catalog_entries
         WHERE library_id = $1 AND type = 'Season' AND index_number = 1 ORDER BY id LIMIT 1",
    )
    .bind(tv)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    // Finish one show and start a second. The other 98 have no played
    // episodes and should not require a per-show completion probe.
    sqlx::query(
        "INSERT INTO user_item_data (user_id, content_id, played)
         SELECT $1::uuid, content_id, TRUE FROM catalog_entries
         WHERE type='Episode' AND series_id=$2
         UNION ALL
         (SELECT $1::uuid, content_id, TRUE FROM catalog_entries
          WHERE type='Episode' AND series_id <> $2 AND parent_index_number=1
          ORDER BY id LIMIT 1)",
    )
    .bind(user)
    .bind(series)
    .execute(&mut *tx)
    .await
    .unwrap();
    // These fixtures live only in the disposable planner database. Give
    // index-only scans the same visibility map as a maintained catalog.
    tx.commit().await.unwrap();
    pool.execute(
        "VACUUM (ANALYZE) media_entities, media_presentations, media_versions,
                          people, person_credits, user_item_data",
    )
    .await
    .unwrap();
    let indexes: Vec<String> = sqlx::query_scalar(
        "SELECT indexname::text FROM pg_indexes WHERE schemaname = 'public'
         AND ((tablename IN ('media_entities', 'media_versions', 'user_item_data', 'person_credits', 'images', 'media_entity_provider_ids', 'people')
               AND indexdef LIKE '% USING btree %')
           OR (tablename = 'people' AND indexdef LIKE '% USING gin %'))",
    )
    .fetch_all(&pool)
    .await
    .unwrap();

    // Capture the actual prepared statement and replay it with the same bindings.
    macro_rules! check_page {
        ($case:expr, $call:expr, [$($bind:expr),+ $(,)?], $rows:expr, $indexes:expr $(, $fetch:ident)? $(,)?) => {{
            clear_search_statements(&capture).await;
            $call.await.unwrap();
            let sql = captured_page_sql(&capture, $case).await;
            let query = |sql: String| sqlx::query(sqlx::AssertSqlSafe(sql))$(.bind($bind))+;
            let plan = query(format!(
                "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, FORMAT JSON) {sql}"
            ))
            .fetch_one(&pool)
            .await
            .unwrap();
            let plan = plan.get(0);
            crate::common::report_query_plan($case, &sql, &plan);
            assert_core_page_plan($case, &plan, $rows, &indexes, $indexes);
            $(query(sql).$fetch(&pool).await.unwrap())?
        }};
    }

    let kind = check_page!(
        "Parent routing",
        items::item_type_for_version(&capture, series),
        [series],
        1,
        &[&["media_versions_pkey"]],
        fetch_one,
    );
    assert_eq!(kind.len(), 1);
    assert_eq!(kind.get::<String, _>(0), "Series");

    let parents = vec![series];
    check_page!(
        "Series parent without images",
        items::get_visible_by_ids_projected(
            &capture,
            &parents,
            items::MediaItemFields { images: false, ..items::MediaItemFields::BASIC },
            Default::default(),
        ),
        [&parents],
        1,
        &[&["media_versions_pkey"]],
    );
    let sql = captured_page_sql(&capture, "Series parent without images").await;
    assert!(!sql.contains("image_tags"), "{sql}");

    let page = ItemQuery {
        fields: items::MediaItemFields::BASIC,
        collapse_media_versions: true,
        skip_total_count: true,
        limit: Some(20),
        ..Default::default()
    };
    let latest = ItemQuery {
        library_id: Some(movies),
        library_ids: Some(visible.clone()),
        item_types: Some(vec!["Movie".into()]),
        sort_by: Some("DateCreated".into()),
        sort_order: Some("Descending".into()),
        ..page.clone()
    };
    check_page!(
        "Home Latest",
        items::query_items(&capture, &latest),
        [movies, 20_i64, 0_i64],
        20,
        &[&[
            "media_entities_library_type_created_idx",
            "media_entities_catalog_type_created_idx",
            "media_entities_catalog_created_idx",
        ]],
    );

    let basic_sql = captured_page_sql(&capture, "Home Latest").await;
    assert!(basic_sql.contains("image_tags"));
    for omitted in ["provider_ids", "overview", "people", "genres", "media_sources", "chapters"] {
        assert!(!basic_sql.contains(omitted), "unrequested {omitted}: {basic_sql}");
    }
    let overview = ItemQuery {
        fields: items::MediaItemFields { overview: true, ..items::MediaItemFields::BASIC },
        ..latest.clone()
    };
    let no_images = ItemQuery {
        fields: items::MediaItemFields { images: false, ..overview.fields },
        ..latest.clone()
    };
    check_page!(
        "Latest without images",
        items::query_items(&capture, &no_images),
        [movies, 20_i64, 0_i64],
        20,
        &[],
    );
    let sql = captured_page_sql(&capture, "Latest without images").await;
    assert!(sql.contains("overview") && !sql.contains("image_tags"), "{sql}");
    check_page!(
        "Latest with overview only",
        items::query_items(&capture, &overview),
        [movies, 20_i64, 0_i64],
        20,
        &[],
    );
    let sql = captured_page_sql(&capture, "Latest with overview only").await;
    assert!(sql.contains("overview"));
    for omitted in ["provider_ids", "people", "genres", "media_sources", "chapters"] {
        assert!(!sql.contains(omitted), "unrequested {omitted}: {sql}");
    }

    for (case, enable_pinyin_sort, index) in [
        ("Movie page", false, "media_entities_library_type_sort_name_idx"),
        ("Movie pinyin page", true, "media_entities_pinyin_sort_idx"),
    ] {
        let movie_page = ItemQuery {
            sort_by: Some("SortName".into()),
            sort_order: Some("Ascending".into()),
            limit: Some(50),
            enable_pinyin_sort,
            ..latest.clone()
        };
        check_page!(
            case,
            items::query_items(&capture, &movie_page),
            [movies, 50_i64, 0_i64],
            50,
            &[&[index]],
        );
    }

    // The visible libraries contain one TV library. Count every possible
    // direct parent, including series with only season-linked episodes.
    let parent_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM media_entities
         WHERE library_id = $1 AND type IN ('Series', 'Season')"
    ).bind(tv).fetch_one(&pool).await.unwrap();
    let mixed = ItemQuery {
        library_ids: Some(visible.clone()),
        item_types: Some(vec!["Movie".into(), "Series".into()]),
        sort_by: Some("DateLastContentAdded,DateCreated".into()),
        sort_order: Some("Descending".into()),
        ..page.clone()
    };
    let scoped = ItemQuery {
        library_id: Some(tv),
        item_types: Some(vec!["Series".into()]),
        ..mixed.clone()
    };
    {
        let case = "Grouped Latest";
        clear_search_statements(&capture).await;
        items::query_items(&capture, &mixed).await.unwrap();
        let sql = captured_page_sql(&capture, case).await;
        let normalized = sql.replace('"', "");
        assert_eq!(normalized.matches("JOIN LATERAL").count(), 1, "{sql}");
        assert!(normalized.contains("ep.tv_parent_id = folder.id"), "{sql}");
        assert!(normalized.contains("ORDER BY ep.date_created DESC LIMIT $1"), "{sql}");
        assert!(!normalized.contains("FROM catalog_entries ep"), "{sql}");
        let plan: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, FORMAT JSON) {sql}"
        )))
        .bind(1_i64)
        .bind(&visible)
        .bind(&visible)
        .bind(20_i64)
        .bind(0_i64)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(plan[0]["Plan"]["Actual Rows"].as_f64(), Some(20.0));
        crate::common::report_query_plan(case, &sql, &plan);
        assert_latest_episode_reads(&sql, &plan, parent_count);
        assert_core_page_plan(case, &plan, 20, &indexes, &[&["media_entities_tv_parents_idx"]]);
    }
    {
        let case = "Single library Latest";
        clear_search_statements(&capture).await;
        items::query_items(&capture, &scoped).await.unwrap();
        let sql = captured_page_sql(&capture, case).await;
        let normalized = sql.replace('"', "");
        assert!(normalized.contains("recent_episodes AS MATERIALIZED"), "{sql}");
        assert!(normalized.contains("__linlang_reverse_proven"), "{sql}");
        let plan: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, FORMAT JSON) {sql}"
        )))
        .bind(tv)
        .bind(2048_i64)
        .bind(20_i64)
        .bind(256_i64)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(plan[0]["Plan"]["Actual Rows"].as_f64(), Some(20.0));
        crate::common::report_query_plan(case, &sql, &plan);
        assert_core_page_plan(
            case,
            &plan,
            20,
            &indexes,
            &[&["media_entities_recent_episodes_idx"]],
        );
    }

    let season_latest = ItemQuery {
        item_type: Some("Season".into()),
        series_id: Some(series),
        library_ids: Some(visible.clone()),
        sort_by: Some("DateLastMediaAdded".into()),
        sort_order: Some("Descending".into()),
        ..page.clone()
    };
    clear_search_statements(&capture).await;
    items::query_items(&capture, &season_latest).await.unwrap();
    let sql = captured_page_sql(&capture, "Seasons by latest episode").await;
    let plan: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, FORMAT JSON) {sql}"
    )))
    .bind(&visible).bind(series)
    .bind("Series").bind("Season").bind(20_i64).bind(0_i64)
    .fetch_one(&pool).await.unwrap();
    assert_eq!(plan[0]["Plan"]["Actual Rows"].as_f64(), Some(2.0));
    crate::common::report_query_plan("Season Latest", &sql, &plan);
    // One indexed maximum for each of the two seasons, regardless of length.
    assert_latest_episode_reads(&sql, &plan, 2);

    // One snapshot supplies the exact count and the page. 132 movies
    // and the complete show match. The partially played show does not.
    for (case, is_played, expected) in [
        ("Played movies and shows", true, 133),
        ("Unplayed movies and shows", false, 1967),
    ] {
        let played = ItemQuery {
            user_id: Some(user),
            is_played: Some(is_played),
            skip_total_count: false,
            sort_by: Some("DateCreated".into()),
            ..mixed.clone()
        };
        let played_rows = check_page!(
            case,
            items::query_items(&capture, &played),
            [&visible, user, user, user, 20_i64, 0_i64],
            20,
            &[
                &["media_entities_tv_idx", "media_entities_episode_parent_created_idx"],
                &["media_entities_content_idx"],
            ],
            fetch_all,
        );
        assert!(played_rows.iter().all(|row| row.get::<i64, _>("__linlang_total_count") == expected));
    }

    // Items joins sort_user_data first and filters user_data with EXISTS.
    // Only the dedicated Resume page also requires a non-null last_played_date,
    // which makes the partial resume index eligible.
    let resumable = ItemQuery {
        user_id: Some(user),
        library_ids: Some(visible.clone()),
        is_resumable: Some(true),
        sort_by: Some("DatePlayed".into()),
        sort_order: Some("Descending".into()),
        ..page.clone()
    };
    check_page!(
        "Items IsResumable",
        items::query_items(&capture, &resumable),
        [user, &visible, user, 0_i64, 20_i64],
        20,
        &[
            &["user_item_data_pkey"],
            &["media_entities_content_idx"]
        ],
    );
    check_page!(
        "Home Resume",
        playstate::get_resume_item_page_with_policy(
            &capture,
            user,
            &visible,
            None,
            None,
            None,
            Default::default(),
            0,
            20,
            Default::default(),
        ),
        [
            user,
            &visible,
            None::<i64>,
            None::<Vec<String>>,
            None::<i32>,
            None::<Vec<String>>,
            false,
            0_i64,
            20_i64,
        ],
        20,
        &[
            &["idx_user_item_data_resume_page"],
            &["media_entities_content_idx"],
        ],
    );

    let credit_index: &[&[&str]] = &[&["credits_by_person"]];
    // A mixed page must choose its IDs before loading profiles or artwork.
    // Replay the actual prepared statement, including both visibility scopes.
    let with_people = ItemQuery {
        library_ids: Some(visible.clone()),
        item_types: Some(vec!["Movie".into(), "Person".into()]),
        sort_by: Some("SortName".into()),
        start_index: 20,
        ..page.clone()
    };
    for (case, enable_pinyin_sort, movie_index) in [
        ("Mixed movie and person page", false, "media_entities_library_type_sort_name_idx"),
        ("Mixed movie and person pinyin page", true, "media_entities_pinyin_sort_idx"),
    ] {
        let query = ItemQuery { enable_pinyin_sort, ..with_people.clone() };
        check_page!(
            case,
            items::query_mixed_items(&capture, &query, &[], Default::default()),
            [&visible, 40_i64, &visible, &visible, 40_i64, 20_i64, 20_i64, 1_i64, 1_i64],
            20,
            &[&["credits_by_person"], &["people_pkey"], &["people_display_name_idx"], &[movie_index]],
        );
        let sql = captured_page_sql(&capture, case).await;
        assert!(sql.contains("UNION ALL") && !sql.contains("COUNT(*) OVER"), "{sql}");
        assert!(!sql.contains("media_streams") && !sql.contains("media_sources"), "{sql}");
    }
    // A series-specific sort on movies must not join the entire season
    // relation to obtain a parent index which can only come from the movie.
    let by_series = ItemQuery {
        sort_by: Some("SeriesPresentation,SortName".into()),
        ..with_people.clone()
    };
    check_page!(
        "Mixed movies without season lookup",
        items::query_mixed_items(&capture, &by_series, &[], Default::default()),
        [&visible, 40_i64, &visible, &visible, 40_i64, 20_i64, 20_i64, 1_i64, 1_i64],
        20,
        credit_index,
    );
    let person_ids = vec![format!("{prefix}1024")];
    let by_person = ItemQuery {
        person_ids: Some(person_ids.clone()),
        ..latest.clone()
    };
    check_page!(
        "Items PersonIds",
        items::query_items(&capture, &by_person),
        [movies, &person_ids, 20_i64, 0_i64],
        1,
        credit_index,
    );

    // /Persons resolves the page by scoped person IDs in one statement.
    let actor = "actor 1024";
    let pattern = format!("%{actor}%");
    let video_types: &[&str] = &["Movie", "Series", "Season", "Episode", "Video", "Trailer"];
    let visible_tax_scope = taxonomy::TaxonomyScope {
        visible_library_ids: &visible,
        include_item_types: None,
        parent_id: None,
        recursive: true,
        policy: Default::default(),
        entity_scope: taxonomy::EntityScope::All,
    };
    for (label, kind, expected) in [
        ("Sparse genres", taxonomy::TaxonomyKind::Genres, "Drama"),
        ("Sparse studios", taxonomy::TaxonomyKind::Studios, "Studio"),
    ] {
        let dictionary = check_page!(
            label,
            visible_tax_scope.list_values(&capture, kind, video_types, Default::default()),
            [
                video_types, &visible, None::<Vec<String>>, None::<i64>, true,
                None::<i32>, None::<Vec<String>>, false, None::<Vec<i64>>,
            ],
            1,
            &[&["media_entities_facets_idx"]],
            fetch_one,
        );
        assert_eq!(dictionary.get::<String, _>(0), expected);
    }

    let person = check_page!(
        "/Persons search",
        visible_tax_scope.list_person_page(
            &capture,
            video_types,
            taxonomy::PersonPageQuery {
                search: Some(actor),
                enable_chinese_search: false,
                descending: false,
                by_date: false,
                favorite: None,
                start: 0,
                limit: 20,
                fields: Default::default(),
                ids: Default::default(),
            },
        ),
        [
            &visible,
            video_types,
            actor,
            &pattern,
            0_i64,
            20_i64,
        ],
        1,
        credit_index,
        fetch_one,
    );
    // The totals CTE emits one row even when the page is empty.
    assert_eq!(person.get::<i64, _>("total"), 1);
    assert_eq!(person.get::<String, _>("name"), "Actor 1024");
    let by_surname = check_page!(
        "/Persons single Han character",
        visible_tax_scope.list_person_page(
            &capture,
            video_types,
            taxonomy::PersonPageQuery {
                search: Some("周"),
                enable_chinese_search: true,
                descending: false,
                by_date: false,
                favorite: None,
                start: 0,
                limit: 20,
                fields: Default::default(),
                ids: Default::default(),
            },
        ),
        [&visible, video_types, "周", "%周%", 0_i64, 20_i64],
        1,
        &[&["people_cjk_unigram_idx"], &["credits_by_person"]],
        fetch_one,
    );
    assert_eq!(by_surname.get::<i64, _>("total"), 1);
    assert_eq!(by_surname.get::<String, _>("name"), "周演员");
    let page_ids = vec![person.get::<i64, _>("id")];
    let targeted = check_page!(
        "/Persons by ID without images",
        visible_tax_scope.list_person_page(
            &capture,
            video_types,
            taxonomy::PersonPageQuery {
                search: None,
                enable_chinese_search: false,
                descending: false,
                by_date: false,
                favorite: None,
                start: 0,
                limit: 1,
                fields: people::PersonListFields {
                    skip_total_count: true,
                    skip_images: true,
                    ..Default::default()
                },
                ids: taxonomy::TaxonomyIds {
                    include: Some(page_ids.clone()),
                    ..Default::default()
                },
            },
        ),
        [&visible, &page_ids, 0_i64, 1_i64],
        1,
        &[&["people_pkey"], &["credits_by_person"]],
        fetch_one,
    );
    assert_eq!(targeted.get::<i64, _>("id"), page_ids[0]);
    let sql = captured_page_sql(&capture, "/Persons by ID without images").await;
    assert!(!sql.replace('"', "").contains(".primary_image_tag"), "{sql}");
    check_page!(
        "Visible records by person ID",
        people::requested_person_ids(
            &capture,
            &ItemQuery {
                library_ids: Some(visible.clone()),
                ids: Some(page_ids.clone()),
                ..Default::default()
            },
            VisibilityPolicy::default(),
        ),
        [&visible, &page_ids],
        1,
        credit_index,
    );
    let restricted_scope = taxonomy::TaxonomyScope {
        policy: VisibilityPolicy {
            parental_rating_limit: Some(100),
            ..Default::default()
        },
        ..visible_tax_scope
    };
    let restricted = check_page!(
        "/Persons search with rating limit",
        restricted_scope.list_person_page(
            &capture,
            video_types,
            taxonomy::PersonPageQuery {
                search: Some(actor),
                enable_chinese_search: false,
                descending: false,
                by_date: false,
                favorite: None,
                start: 0,
                limit: 20,
                fields: Default::default(),
                ids: Default::default(),
            },
        ),
        [&visible, 100_i32, video_types, actor, &pattern, 0_i64, 20_i64],
        1,
        credit_index,
        fetch_one,
    );
    assert_eq!(restricted.get::<i64, _>("id"), page_ids[0]);
    let visible_people = check_page!(
        "Visible people page",
        people::people_page(
            &capture,
            &visible,
            VisibilityPolicy::default(),
            None,
            Some(actor),
            false,
            false,
            false,
            false,
            0,
            20,
            false,
            None,
        ),
        [&visible, actor, &pattern, 20_i64, 0_i64],
        1,
        credit_index,
        fetch_all,
    );
    assert_eq!(visible_people.len(), 1);
    assert_eq!(visible_people[0].get::<String, _>("name"), "Actor 1024");

    let browse = ItemQuery {
        library_ids: Some(visible.clone()),
        sort_by: Some("ParentIndexNumber".into()),
        ..page
    };
    let seasons = ItemQuery {
        series_id: Some(series),
        item_type: Some("Season".into()),
        ..browse.clone()
    };
    check_page!(
        "Show seasons",
        items::query_items(&capture, &seasons),
        [&visible, series, "Series", "Season", 20_i64, 0_i64],
        2,
        &[&["media_entities_tv_idx"]],
    );
    let episodes = ItemQuery {
        season_id: Some(season),
        item_type: Some("Episode".into()),
        ..browse
    };
    check_page!(
        "Season episodes",
        items::query_items(&capture, &episodes),
        [&visible, season, "Season", 20_i64, 0_i64],
        10,
        &[&["media_entities_tv_idx", "media_entities_episode_parent_created_idx"]],
    );
    let children = ItemQuery {
        parent_id: Some(season),
        season_id: None,
        library_ids: None,
        ..episodes
    };
    check_page!(
        "Direct parent episodes",
        items::query_items(&capture,&children),
        [season,season,season,20_i64,0_i64],
        10,
        &[&["media_entities_tv_idx","media_entities_episode_parent_created_idx"], &["media_entities_browse_idx"]],
    );
    let direct = ItemQuery { parent_id: Some(series), item_type: None, ..children };
    let seasons = items::query_items(&capture,&direct).await.unwrap().items;
    assert_eq!(seasons.len(),2);
    assert!(seasons.iter().all(|row|row.r#type=="Season"));

    // Cross-check the write-side scope against the view, which is appropriate
    // for display, but expensive to use as a reverse lookup.
    let root:i64=sqlx::query_scalar("SELECT entity_id FROM media_versions WHERE id=$1").bind(series).fetch_one(&pool).await.unwrap();
    let expected: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM catalog_entries WHERE series_entity_id=$1 ORDER BY id",
    ).bind(root).fetch_all(&pool).await.unwrap();
    clear_search_statements(&capture).await;
    items::reset_metadata_fields_for_versions(&capture,&[series]).await.unwrap();
    let sql:String = sqlx::query_scalar(
        r#"SELECT statement FROM pg_prepared_statements
           WHERE statement LIKE 'SELECT "id" FROM "media_entities" WHERE %"tv_parent_id"%UNION ALL%'
             AND cardinality(parameter_types)=3"#,
    ).fetch_one(&capture).await.unwrap();
    let roots = [root];
    let query = |sql:String| sqlx::query_scalar::<_,i64>(sqlx::AssertSqlSafe(sql))
        .bind(roots.as_slice()).bind(roots.as_slice()).bind("Season");
    let mut descendants = query(sql.clone()).fetch_all(&pool).await.unwrap();
    descendants.sort_unstable();
    assert_eq!(descendants, expected);
    let plan: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, COSTS OFF, FORMAT JSON) {sql}"
    ))).bind(roots.as_slice()).bind(roots.as_slice()).bind("Season").fetch_one(&pool).await.unwrap();
    crate::common::report_query_plan("Series reset scope", &sql, &plan);
    let (nodes, used) = collect_explain_json_nodes_and_indexes(&plan);
    assert!(!nodes.iter().any(|node|node.contains("Seq Scan")), "{plan}");
    assert!(used.iter().any(|idx|idx=="media_entities_tv_idx"),"{plan}");
    sqlx::raw_sql(
        "INSERT INTO images (entity_id, image_type,path,tag)
         SELECT id,CASE WHEN id%2=0 THEN 'Primary' ELSE 'Backdrop' END,'/test/'||id,'tag'
         FROM media_entities;
         ANALYZE images",
    ).execute(&pool).await.unwrap();
    let artwork = check_page!(
        "Cover artwork",
        items::query_cover_artwork(&capture, &latest),
        [movies,20_i64,0_i64],
        20,
        &[&["images_entity_slot"]],
        fetch_all,
    );
    assert!(artwork.iter().all(|row| row.len()==2 && row.get::<bool,_>(1)));
    let cover_sql = captured_page_sql(&capture, "Cover artwork").await;
    for extra in ["image_tags","provider_ids","people","media_streams","media_sources","chapters"]{
        assert!(!cover_sql.contains(extra), "unexpected {extra} in {cover_sql}");
    }

    // A sparse export must start from this user's watched rows. A second
    // account's thousands of events and the unplayed catalog are irrelevant.
    let export_user: Uuid = sqlx::query_scalar(
        "INSERT INTO users(name,password_hash) VALUES ('export-scope','') RETURNING id",
    ).fetch_one(&pool).await.unwrap();
    sqlx::query(
        "INSERT INTO user_item_data(user_id,content_id,played)
         SELECT DISTINCT ON (type) $1, content_id, TRUE FROM media_entities
         WHERE library_id=ANY($2) AND type IN ('Movie','Episode') ORDER BY type,id",
    ).bind(export_user).bind(&visible).execute(&pool).await.unwrap();
    pool.execute("ANALYZE user_item_data").await.unwrap();
    use emby_db::repo::scrobble::{self, SyncScope};
    let sync_indexes = &[
        &["idx_user_item_data_played","user_item_data_pkey"][..], &["media_entities_content_idx"][..]
    ];
    check_page!(
        "Watched movie export",
        scrobble::list_syncable_movies(&capture,export_user,&visible,Default::default(),SyncScope::Watched),
        [export_user,&visible],
        1, sync_indexes,
    );
    check_page!(
        "Watched episode export",
        scrobble::list_syncable_episodes(&capture,export_user,&visible,Default::default(),SyncScope::Watched),
        [export_user,&visible],
        1, sync_indexes,
    );
    assert_stream_reference_plan(&pool,&capture).await;

    // A home page fixture has only 100 series, cheap enough to read them
    // all by type. Give the import checks a separate, catalog-sized set of
    // provider keys, including shows that don't have a local file yet.
    sqlx::query(
        "WITH c AS (
            INSERT INTO content_identities(type) SELECT 'Series' FROM generate_series(1,10000) RETURNING id
         ) INSERT INTO media_entities (library_id,type,name,is_folder,content_id)
           SELECT $1,'Series','Pending '||id,TRUE,id FROM c"
    ).bind(tv).execute(&pool).await.unwrap();
    sqlx::query(
        "INSERT INTO media_entity_provider_ids(entity_id, library_id, media_type, provider, external_id)
         SELECT id, library_id, type, 'imdb', 'tt' || primary_version_id FROM media_entities
         WHERE primary_version_id IS NOT NULL
         UNION ALL
         SELECT id, library_id, type, provider, id::text FROM media_entities
         CROSS JOIN (VALUES ('tmdb'),('tvdb')) AS sources(provider)"
    ).execute(&pool).await.unwrap();
    pool.execute("ANALYZE media_entities").await.unwrap();
    pool.execute("ANALYZE media_entity_provider_ids").await.unwrap();
    let ext = format!("tt{series}");
    let providers = ["imdb".to_string()];
    let ids = [ext.clone()];
    let direct_key = ("Series".to_string(), "IMDB".to_string(), ext.to_ascii_uppercase());
    let row = check_page!(
        "Import by provider",
        items::entity_candidates_by_providers(&capture, &[direct_key]),
        [vec!["Series".to_string()], &providers[..], &ids[..]],
        1, &[&["media_entity_provider_ids_lookup_idx"]], fetch_one,
    );
    assert_eq!(row.get::<i64,_>("version_id"), series);
    let child_key = ("IMDB".into(), ext.to_ascii_uppercase(), "Episode".into(), Some(1), Some(2), None);
    let child = check_page!(
        "Import via series provider",
        items::tv_child_candidates_by_series_providers(&capture, &[child_key]),
        [&providers[..], &ids[..], vec!["Episode".to_string()], vec!["1".to_string()], vec!["2".to_string()], vec![String::new()]],
        1, &[&["media_entity_provider_ids_lookup_idx"],&["media_entities_tv_idx"]], fetch_one,
    );
    let content_id = child.get::<i64,_>("content_id");
    assert_eq!(child.get::<String,_>("series_external_id"), ext);
    assert_eq!(child.get::<i32,_>("parent_index_number"), 1);
    assert_eq!(child.get::<i32,_>("index_number"), 2);
    assert_deferred_episode_match(&pool, &capture, ext, content_id).await;

    // A rare non-collapsed type must seek by library and type while still
    // returning both files. Do not equate version.id with primary_version_id.
    sqlx::query(
        "WITH identity AS (
             INSERT INTO content_identities(type) VALUES ('Trailer') RETURNING id
         ), entity AS (
             INSERT INTO media_entities(library_id, type, name, sort_name, content_id)
             SELECT $1, 'Trailer', 'Teaser', 'teaser', id FROM identity RETURNING id
         ), presentation AS (
             INSERT INTO media_presentations(entity_id, library_id)
             SELECT id, $1 FROM entity RETURNING id, entity_id
         )
         INSERT INTO media_versions(entity_id, presentation_id, library_id, path)
         SELECT entity_id, id, $1, '/tmp/plan/teaser-' || n || '.mkv'
         FROM presentation CROSS JOIN generate_series(1,2) g(n)"
    ).bind(movies).execute(&pool).await.unwrap();
    let trailers = ItemQuery {
        library_ids: Some(visible.clone()),
        item_type: Some("Trailer".into()),
        ..Default::default()
    };
    let rows = check_page!(
        "Trailer versions by library and type",
        items::query_items(&capture, &trailers),
        [&visible,"Trailer",0_i64],
        2, &[&["media_entities_library_type_sort_name_idx", "media_entities_library_type_created_idx",
                 "media_entities_library_type_premiere_idx"]],
        fetch_all,
    );
    assert_ne!(rows[0].get::<i64,_>("id"), rows[1].get::<i64,_>("id"));
    assert_eq!(rows[0].get::<i64,_>("entity_id"), rows[1].get::<i64,_>("entity_id"));
    })
    .await;
}

/// Removing one stream must protect any other owner, including a path-only
/// import. A negative lookup is important here: it must not read every file.
async fn assert_stream_reference_plan(pool: &sqlx::PgPool, capture: &sqlx::PgPool) {
    use sqlx::Row;
    sqlx::query(
        r#"UPDATE media_versions SET media_streams = CASE
            WHEN id%10=0 THEN jsonb_build_array(jsonb_build_object('Path','/ext/'||id||'.srt'))
            WHEN id%10=1 THEN '[{"Type":"Video"}, {"Path":"/shared.srt"}]'::jsonb
            WHEN id%10=2 THEN '[[{"Path":"/nested.srt"}], {"Path":null}]'::jsonb
            ELSE '[{"Type":"Video"},{"Type":"Subtitle","Codec":"mov_text"}]'::jsonb END"#,
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query("VACUUM (ANALYZE) media_versions")
        .execute(pool)
        .await
        .unwrap();
    let probe_id: i64 =
        sqlx::query_scalar("SELECT id FROM media_versions WHERE id % 10 = 3 ORDER BY id LIMIT 1")
            .fetch_one(pool)
            .await
            .unwrap();
    let observed_probe = items::get_by_id(pool, probe_id).await.unwrap().unwrap();
    clear_search_statements(capture).await;
    for (path, expected) in [
        ("/shared.srt", true),
        ("/nested.srt", false),
        ("/missing.srt", false),
    ] {
        let ((), still_referenced) =
            items::edit_media_streams_and_check_paths::<_, emby_db::DbError>(
                capture,
                &observed_probe,
                &[path],
                |_| Ok(()),
            )
            .await
            .unwrap();
        assert_eq!(still_referenced, expected, "{path}");
    }
    let sql: String = sqlx::query_scalar(
        r#"SELECT statement FROM pg_prepared_statements
           WHERE statement LIKE 'SELECT % FROM "media_versions" WHERE %jsonb_path_query_array%'
           AND statement NOT LIKE '%pg_prepared_statements%'"#,
    )
    .fetch_one(capture)
    .await
    .unwrap();
    let actual: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, COSTS OFF, FORMAT JSON) {sql}"
    )))
    .bind("/missing.srt")
    .bind(1_i64)
    .fetch_one(pool)
    .await
    .unwrap();
    let generic: serde_json::Value = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "EXPLAIN (GENERIC_PLAN, COSTS OFF, FORMAT JSON) {sql}"
    )))
    .fetch_one(pool)
    .await
    .unwrap()
    .get(0);
    crate::common::report_query_plan("External stream path", &sql, &actual);
    let (nodes, indexes) = collect_explain_json_nodes_and_indexes(&actual);
    assert!(
        !nodes.iter().any(|node| node.contains("Seq Scan")),
        "{actual}"
    );
    assert!(
        indexes
            .iter()
            .any(|i| i == "media_versions_stream_paths_idx"),
        "{actual}"
    );
    // GENERIC_PLAN has no Actual Loops. Check the selected access path
    // separately, without counting unexecuted nodes in ANALYZE plans.
    let generic = generic.to_string();
    assert!(!generic.contains("Seq Scan"), "{generic}");
    assert!(
        generic.contains("media_versions_stream_paths_idx"),
        "{generic}"
    );
}

/// Metadata edits have both an existing content ID and incoming provider
/// aliases. Capture the real edit statement, including its bind parameter order.
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn test_pg19_identity_lookup_reads_only_candidate_aliases() {
    use sqlx::Row;
    with_isolated_planner_db(|pool, capture| async move {
        let library = crate::common::insert_test_library(&pool, "Identity", "movies").await;
        let mut item = crate::common::empty_media_insert("Test".into(), "Movie", library);
        item.provider_ids = json!({"Tmdb":"120"});
        let id = items::insert(&pool, &item).await.unwrap();
        let owner = crate::common::content_for_version(&pool, id).await;
        sqlx::raw_sql(
            "WITH owners AS (
                INSERT INTO content_identities (type)
                SELECT 'Movie' FROM generate_series(1, 20000) RETURNING id
             )
             INSERT INTO content_keys (data_key, content_id)
             SELECT 'alias-' || id, id FROM owners;
             ANALYZE content_keys",
        )
        .execute(&pool)
        .await
        .unwrap();
        clear_search_statements(&capture).await;
        let update = items::MediaItemUpdate {
            provider_ids: Some(json!({"Tmdb":"120","Imdb":"tt0000120"})),
            ..Default::default()
        };
        items::update_metadata(&capture, id, &update).await.unwrap();
        assert_eq!(crate::common::content_for_version(&pool, id).await, owner);
        let sql: String = sqlx::query_scalar(
            r#"SELECT statement FROM pg_prepared_statements
               WHERE statement LIKE 'SELECT "content_keys"."data_key"%'
                 AND statement LIKE '%"content_keys"."data_key" = ANY%'
                 AND cardinality(parameter_types)=2"#,
        )
        .fetch_one(&capture)
        .await
        .unwrap();

        // The supplied ID and a matching alias may refer to the same identity.
        let other: (i64, String) = sqlx::query_as(
            "SELECT content_id, data_key FROM content_keys WHERE data_key LIKE 'alias-%' LIMIT 1",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let alias: String =
            sqlx::query_scalar("SELECT data_key FROM content_keys WHERE content_id = $1 LIMIT 1")
                .bind(owner)
                .fetch_one(&pool)
                .await
                .unwrap();
        let aliases = vec![other.1, alias];
        let rows: Vec<(String, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(sql.clone()))
            .bind(&aliases)
            .bind([owner].as_slice())
            .fetch_all(&pool)
            .await
            .unwrap();
        let expected: i64 =
            sqlx::query_scalar("SELECT count(*) FROM content_keys WHERE content_id=$1")
                .bind(owner)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(rows.len() as i64, expected + 1);
        assert_eq!(rows.iter().filter(|r| r.1 == other.0).count(), 1);
        assert_eq!(
            rows.iter().filter(|r| r.1 == owner).count() as i64,
            expected
        );
        let plan: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, COSTS OFF, FORMAT JSON) {sql}"
        )))
        .bind(&aliases)
        .bind([owner].as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        crate::common::report_query_plan("Metadata content aliases", &sql, &plan);
        let (nodes, indexes) = collect_explain_json_nodes_and_indexes(&plan);
        assert!(
            !nodes.iter().any(|node| node.contains("Seq Scan")),
            "{plan}"
        );
        for name in ["content_keys_pkey", "content_keys_content_idx"] {
            assert!(indexes.iter().any(|i| i == name), "{plan}");
        }
        let generic: serde_json::Value = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "EXPLAIN (GENERIC_PLAN, COSTS OFF, FORMAT JSON) {sql}"
        )))
        .fetch_one(&pool)
        .await
        .unwrap()
        .get(0);
        assert!(!generic.to_string().contains("Seq Scan"), "{generic}");
        assert_deferred_alias_batch(&pool, &capture).await;
    })
    .await;
}

async fn assert_deferred_episode_match(
    pool: &sqlx::PgPool,
    capture: &sqlx::PgPool,
    ext: String,
    content_id: i64,
) {
    use emby_db::repo::user_data_key::{ResolvedMediaRef, resolve_media_refs_locked_in_tx};
    let reference = ResolvedMediaRef::DeferredProviderKey {
        canonical_key: format!("episode:imdb:{ext}:s1:e2"),
        media_type: "Episode".into(),
        lookup_providers: vec![("imdb".into(), ext.clone())],
        item_providers: vec![],
        parent_index_number: Some(1),
        index_number: Some(2),
        index_number_end: None,
    };
    clear_search_statements(capture).await;
    let tx = emby_db::begin_tx(capture).await.unwrap();
    let result = resolve_media_refs_locked_in_tx(&tx, &[reference])
        .await
        .unwrap();
    let row = result[0].as_ref().unwrap();
    assert!(!row.is_deferred);
    assert_eq!(row.content_id, content_id);
    tx.commit().await.unwrap();
    let sql: String = sqlx::query_scalar(
        "SELECT statement FROM pg_prepared_statements WHERE statement LIKE 'WITH queries AS (%via_series%'",
    ).fetch_one(capture).await.unwrap();
    let plan: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, COSTS OFF, FORMAT JSON) {sql}"
    )))
    .bind(
        json!([{"slot":0,"media_type":"Episode","provider":"imdb","external_id":ext,
          "via_series":true,"parent_idx":1,"idx":2,"idx_end":null}]),
    )
    .fetch_one(pool)
    .await
    .unwrap();
    crate::common::report_query_plan("Deferred episode by series provider", &sql, &plan);
    assert_eq!(plan[0]["Plan"]["Actual Rows"].as_f64(), Some(1.0));
    let (_, indexes) = collect_explain_json_nodes_and_indexes(&plan);
    for index in [
        "media_entity_provider_ids_lookup_idx",
        "media_entities_tv_idx",
    ] {
        assert!(indexes.iter().any(|name| name == index), "{plan}");
    }
}

async fn assert_deferred_alias_batch(pool: &sqlx::PgPool, capture: &sqlx::PgPool) {
    use emby_db::repo::user_data_key::{ResolvedMediaRef, resolve_media_refs_locked_in_tx};
    let mut refs: Vec<_> = (0..64)
        .rev()
        .map(|i| ResolvedMediaRef::DeferredProviderKey {
            canonical_key: format!("movie:tmdb:pending-{i}"),
            media_type: "Movie".into(),
            lookup_providers: vec![("tmdb".into(), format!("pending-{i}"))],
            item_providers: vec![],
            parent_index_number: None,
            index_number: None,
            index_number_end: None,
        })
        .collect();
    refs.push(ResolvedMediaRef::DeferredProviderKey {
        canonical_key: "episode:tmdb:pending-s:s1:e2".into(),
        media_type: "Episode".into(),
        lookup_providers: vec![("tmdb".into(), "pending-s".into())],
        item_providers: vec![],
        parent_index_number: Some(1),
        index_number: Some(2),
        index_number_end: None,
    });
    refs.push(refs[0].clone());
    clear_search_statements(capture).await;
    let tx = emby_db::begin_tx(capture).await.unwrap();
    let result = resolve_media_refs_locked_in_tx(&tx, &refs).await.unwrap();
    let ids: Vec<_> = result
        .iter()
        .map(|r| {
            let row = r.as_ref().unwrap();
            assert!(row.is_deferred);
            row.content_id
        })
        .collect();
    assert_eq!(ids[0], ids[65]);
    assert_eq!(
        ids.iter().collect::<std::collections::HashSet<_>>().len(),
        65
    );

    // The batch must take exactly the same lock scopes as a single import.
    let obtained: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM (
             SELECT pg_try_advisory_xact_lock(hashtextextended(k, 0)) AS got
               FROM (SELECT 'udk:movie:tmdb:pending-' || i AS k FROM generate_series(0,63) g(i)
                     UNION ALL SELECT 'udk:show:tmdb:pending-s') scopes
         ) locks WHERE got",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(obtained, 0);
    tx.commit().await.unwrap();
    let kinds: Vec<String> = sqlx::query_scalar(
        "SELECT c.type FROM unnest($1::bigint[]) WITH ORDINALITY AS input(id, pos)
         JOIN content_identities c ON c.id = input.id ORDER BY pos",
    )
    .bind(&ids)
    .fetch_all(pool)
    .await
    .unwrap();
    assert!(kinds[..64].iter().all(|kind| kind == "Movie"));
    assert_eq!(kinds[64], "Episode");
    let tx = emby_db::begin_tx(capture).await.unwrap();
    let again = resolve_media_refs_locked_in_tx(&tx, &refs).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        ids,
        again
            .into_iter()
            .map(|r| r.unwrap().content_id)
            .collect::<Vec<_>>()
    );

    let prepared: Vec<(String, i32)> = sqlx::query_as(
        "SELECT statement, cardinality(parameter_types) FROM pg_prepared_statements
         WHERE statement NOT LIKE '%pg_prepared_statements%'",
    )
    .fetch_all(capture)
    .await
    .unwrap();
    assert!(
        prepared.iter().any(
            |(sql, _)| sql.contains("pg_advisory_xact_lock") && sql.contains("WITH ORDINALITY")
        )
    );
    assert!(
        !prepared
            .iter()
            .any(|(sql, _)| sql.contains("pg_advisory_xact_lock(hashtextextended($1,"))
    );
    for (table, params) in [("content_identities", 64), ("content_keys", 128)] {
        assert!(
            prepared.iter().any(
                |(sql, n)| sql.starts_with(&format!("INSERT INTO \"{table}\"")) && *n == params
            )
        );
    }
    let (sql, _) = prepared
        .iter()
        .find(|(sql, _)| sql.starts_with("SELECT \"content_keys\""))
        .unwrap();
    let keys: Vec<_> = (0..64).map(|i| format!("movie:tmdb:pending-{i}")).collect();
    let plan: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, COSTS OFF, FORMAT JSON) {sql}"
    )))
    .bind(&keys)
    .fetch_one(pool)
    .await
    .unwrap();
    crate::common::report_query_plan("Deferred import aliases", sql, &plan);
    assert_eq!(plan[0]["Plan"]["Actual Rows"].as_f64(), Some(64.0));
    let (nodes, indexes) = collect_explain_json_nodes_and_indexes(&plan);
    assert!(!nodes.iter().any(|n| n == "Seq Scan"), "{plan}");
    assert!(indexes.iter().any(|i| i == "content_keys_pkey"), "{plan}");
}

fn collect_explain_json_nodes_and_indexes(plan: &serde_json::Value) -> (Vec<String>, Vec<String>) {
    let mut node_types = Vec::new();
    let mut used_indexes = Vec::new();
    let mut pending = vec![&plan[0]["Plan"]];
    while let Some(node) = pending.pop() {
        if let Some(node_type) = node["Node Type"].as_str() {
            node_types.push(node_type.to_string());
        }
        if let Some(index) = node["Index Name"].as_str()
            && node["Actual Loops"].as_f64().is_some_and(|n| n > 0.0)
        {
            used_indexes.push(index.to_string());
        }
        if let Some(children) = node["Plans"].as_array() {
            pending.extend(children.iter());
        }
    }
    (node_types, used_indexes)
}

#[tokio::test]
#[ignore]
async fn test_pg19_catalog_cjk_unigram_index_and_single_pass_count() {
    with_isolated_planner_db(|pool, capture| async move {
        let suffix = Uuid::new_v4().simple().to_string();

        // 1. Verify schema index & SQL unigram extractor directly.
        let unigram_idx_def: String = sqlx::query_scalar(
            "SELECT indexdef FROM pg_indexes
             WHERE schemaname = 'public'
               AND indexname = 'media_entities_catalog_cjk_unigram_idx'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(
            unigram_idx_def.contains("USING gin")
                && unigram_idx_def.contains("linlang_search_cjk_unigrams(search_text)"),
            "unexpected unigram indexdef: {unigram_idx_def}"
        );

        for (input, expected) in [
            ("abc123猫龙猫!@#", vec!["猫", "龙"]),
            (
                "\u{3400}\u{F900}\u{20000}a1",
                vec!["\u{3400}", "\u{F900}", "\u{20000}"],
            ),
            ("", vec![]),
            ("hello 123 あが。", vec![]),
        ] {
            let mut got: Vec<String> =
                sqlx::query_scalar("SELECT linlang_search_cjk_unigrams($1)")
                    .bind(input)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            got.sort_unstable();
            let mut exp: Vec<String> = expected.into_iter().map(str::to_string).collect();
            exp.sort_unstable();
            assert_eq!(got, exp, "linlang_search_cjk_unigrams({input:?})");
        }

        // 2. Seed catalog Movies/Series + a non-catalog Episode + 4,000 filler Movies.
        let movies_lib = emby_db::repo::libraries::insert(
            &pool,
            &format!("CjkUnigramMovies_{suffix}"),
            "movies",
            &json!([format!("/tmp/cjk_movies_{suffix}")]),
            &json!({}),
        )
        .await
        .unwrap();
        let tv_lib = emby_db::repo::libraries::insert(
            &pool,
            &format!("CjkUnigramTv_{suffix}"),
            "tvshows",
            &json!([format!("/tmp/cjk_tv_{suffix}")]),
            &json!({}),
        )
        .await
        .unwrap();

        for (title, fname) in [
            ("猫和老鼠", "tom_jerry.mkv"),
            ("黑貓警長", "black_cat.mkv"),
            ("蝙蝠侠：黑暗骑士", "batman.mkv"),
        ] {
            items::insert(
                &pool,
                &movie_insert(
                    movies_lib,
                    title,
                    format!("/tmp/cjk_movies_{suffix}/{fname}"),
                    json!([]),
                    json!([]),
                ),
            )
            .await
            .unwrap();
        }

        items::insert(
            &pool,
            &MediaItemInsert {
                name: "龙猫".to_string(),
                sort_name: Some("龙猫".to_string()),
                item_type: "Series".to_string(),
                is_folder: true,
                is_synthetic: true,
                path: None,
                library_id: tv_lib,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let ordinary_show_id = items::insert(
            &pool,
            &MediaItemInsert {
                name: "Ordinary Show".to_string(),
                sort_name: Some("ordinary show".to_string()),
                item_type: "Series".to_string(),
                is_folder: true,
                is_synthetic: true,
                path: None,
                library_id: tv_lib,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        items::insert(
            &pool,
            &MediaItemInsert {
                name: "猫之日".to_string(),
                sort_name: Some("猫之日".to_string()),
                item_type: "Episode".to_string(),
                parent_id: Some(ordinary_show_id),
                series_id: Some(ordinary_show_id),
                path: Some(format!("/tmp/cjk_tv_{suffix}/ep_cat.mkv")),
                library_id: tv_lib,
                container: Some("mkv".to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let mut tx = pool.begin().await.unwrap();
        sqlx::query(
            r#"WITH c AS (INSERT INTO content_identities(type) SELECT 'Movie' FROM generate_series(1,4000) RETURNING id)
               INSERT INTO media_entities (content_id,library_id,name,sort_name,type,is_folder,search_text)
               SELECT id,$1,
                      'Filler ' || chr(21000 + (i % 500)) || chr(22000 + ((i * 7) % 500)) || ' ' || i,
                      'filler ' || i,
                      'Movie',
                      FALSE,
                      'filler ' || chr(21000 + (i % 500)) || chr(22000 + ((i * 7) % 500)) || ' ' || i
               FROM (SELECT id,row_number() OVER ()::integer AS i FROM c) g"#,
        )
        .bind(movies_lib)
        .execute(&mut *tx)
        .await
        .unwrap();
        add_plan_versions(&mut tx, &[movies_lib]).await;
        tx.commit().await.unwrap();

        sqlx::query("ANALYZE media_entities, media_presentations, media_versions")
            .execute(&pool)
            .await
            .unwrap();

        let visible_libs = vec![movies_lib, tv_lib];
        let expected_cat_titles = sorted_names(
            ["猫和老鼠", "龙猫", "黑貓警長"]
                .into_iter()
                .map(str::to_string),
        );
        let cat_query = |term: &str, chinese: bool, start_index: i64, limit: i64| ItemQuery {
            library_ids: Some(visible_libs.clone()),
            item_types: Some(vec!["Movie".into(), "Series".into()]),
            name_contains: Some(term.into()),
            enable_chinese_search: chinese,
            collapse_media_versions: true,
            start_index,
            limit: Some(limit),
            ..Default::default()
        };
        let capture_statements = |pool: sqlx::PgPool| async move {
            sqlx::query_scalar::<_, String>(
                "SELECT statement FROM pg_prepared_statements
                 WHERE statement LIKE '%\"media_entities\" AS \"media_items\"%'
                   AND statement NOT LIKE '%pg_prepared_statements%'",
            )
            .fetch_all(&pool)
            .await
            .unwrap()
        };

        // 3. SearchTerm=猫 page 1 (StartIndex=0, Limit=1): hits CJK unigram GIN + single-pass COUNT(*) OVER().
        clear_search_statements(&capture).await;
        let p1 = items::query_items(&capture, &cat_query("猫", true, 0, 1))
            .await
            .unwrap();
        assert_eq!(p1.total_count, 3);
        assert_eq!(p1.items.len(), 1);
        let stmts = capture_statements(capture.clone()).await;
        assert_eq!(
            stmts.len(),
            1,
            "expected 1 single-pass statement: {stmts:#?}"
        );
        assert!(
            stmts[0].contains("COUNT(*) OVER()::BIGINT AS __linlang_total_count"),
            "missing windowed count: {}",
            stmts[0]
        );
        let cat_plan: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "EXPLAIN (ANALYZE, FORMAT JSON) {}",
            stmts[0]
        )))
        .bind(&visible_libs)
        .bind("猫")
        .bind("%猫%")
        .bind(1_i64)
        .bind(0_i64)
        .fetch_one(&pool)
        .await
        .unwrap();
        let (nodes, indexes) = collect_explain_json_nodes_and_indexes(&cat_plan);
        assert!(
            indexes
                .iter()
                .any(|idx| idx == "media_entities_catalog_cjk_unigram_idx"),
            "expected media_entities_catalog_cjk_unigram_idx for SearchTerm=猫, got indexes={indexes:?}\n{cat_plan:#}"
        );
        assert!(
            nodes.iter().any(|n| n == "WindowAgg"),
            "expected WindowAgg for single-pass COUNT(*) OVER(), got nodes={nodes:?}\n{cat_plan:#}"
        );

        // 4. SearchTerm=猫 page 2 (StartIndex=1, Limit=1) and page 3 (StartIndex=2, Limit=1).
        clear_search_statements(&capture).await;
        let p2 = items::query_items(&capture, &cat_query("猫", true, 1, 1))
            .await
            .unwrap();
        assert_eq!(p2.total_count, 3);
        assert_eq!(p2.items.len(), 1);
        assert_ne!(p2.items[0].id, p1.items[0].id);
        assert_eq!(capture_statements(capture.clone()).await.len(), 1);

        let p3 = items::query_items(&capture, &cat_query("猫", true, 2, 1))
            .await
            .unwrap();
        assert_eq!(p3.total_count, 3);
        assert_eq!(p3.items.len(), 1);
        let paged_names = sorted_names(
            [
                p1.items[0].name.clone(),
                p2.items[0].name.clone(),
                p3.items[0].name.clone(),
            ]
            .into_iter(),
        );
        assert_eq!(paged_names, expected_cat_titles);

        // 5. Empty past-end page (StartIndex=100, Limit=10) still reports exact TotalRecordCount = 3.
        let past_end = items::query_items(&capture, &cat_query("猫", true, 100, 10))
            .await
            .unwrap();
        assert!(past_end.items.is_empty());
        assert_eq!(past_end.total_count, 3);

        // 6. Empty page 1 (StartIndex=0, Limit=10) returns 0 without a second COUNT(*) query.
        clear_search_statements(&capture).await;
        let miss = items::query_items(&capture, &cat_query("不存在的电影", true, 0, 10))
            .await
            .unwrap();
        assert!(miss.items.is_empty());
        assert_eq!(miss.total_count, 0);
        assert_eq!(capture_statements(capture.clone()).await.len(), 1);

        // 7. Multi-char SearchTerm=蝙蝠侠 still hits catalog bigram GIN + single-pass WindowAgg.
        clear_search_statements(&capture).await;
        let batman = items::query_items(&capture, &cat_query("蝙蝠侠", true, 0, 10))
            .await
            .unwrap();
        assert_eq!(batman.total_count, 1);
        assert_eq!(batman.items.len(), 1);
        assert_eq!(batman.items[0].name, "蝙蝠侠：黑暗骑士");
        let stmts = capture_statements(capture.clone()).await;
        assert_eq!(stmts.len(), 1, "expected 1 statement for 蝙蝠侠: {stmts:#?}");
        let batman_plan: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "EXPLAIN (ANALYZE, FORMAT JSON) {}",
            stmts[0]
        )))
        .bind(&visible_libs)
        .bind("蝙蝠侠")
        .bind("%蝙蝠侠%")
        .bind(10_i64)
        .bind(0_i64)
        .fetch_one(&pool)
        .await
        .unwrap();
        let (nodes, indexes) = collect_explain_json_nodes_and_indexes(&batman_plan);
        assert!(
            indexes
                .iter()
                .any(|idx| idx == "media_entities_catalog_chinese_search_bigram_idx"),
            "expected media_entities_catalog_chinese_search_bigram_idx for SearchTerm=蝙蝠侠, got indexes={indexes:?}\n{batman_plan:#}"
        );
        assert!(
            nodes.iter().any(|n| n == "WindowAgg"),
            "expected WindowAgg for 蝙蝠侠, got nodes={nodes:?}\n{batman_plan:#}"
        );

        // 8. Traditional Chinese single-char SearchTerm=貓 finds simplified 猫 titles and uses unigram GIN.
        clear_search_statements(&capture).await;
        let trad = items::query_items(&capture, &cat_query("貓", true, 0, 10))
            .await
            .unwrap();
        assert_eq!(trad.total_count, 3);
        assert_eq!(
            sorted_names(trad.items.into_iter().map(|r| r.name)),
            expected_cat_titles
        );
        let stmts = capture_statements(capture.clone()).await;
        assert_eq!(stmts.len(), 1, "expected 1 statement for 貓: {stmts:#?}");
        let trad_plan: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "EXPLAIN (ANALYZE, FORMAT JSON) {}",
            stmts[0]
        )))
        .bind(&visible_libs)
        .bind("猫")
        .bind("%猫%")
        .bind("貓")
        .bind("%貓%")
        .bind(10_i64)
        .bind(0_i64)
        .fetch_one(&pool)
        .await
        .unwrap();
        let (nodes, indexes) = collect_explain_json_nodes_and_indexes(&trad_plan);
        assert!(
            indexes
                .iter()
                .any(|idx| idx == "media_entities_catalog_cjk_unigram_idx"),
            "expected media_entities_catalog_cjk_unigram_idx for SearchTerm=貓, got indexes={indexes:?}\n{trad_plan:#}"
        );
        assert!(
            nodes.iter().any(|n| n == "WindowAgg"),
            "expected WindowAgg for 貓, got nodes={nodes:?}\n{trad_plan:#}"
        );

        // Strict enable_chinese_search=false parity on single-char CJK.
        let trad_strict = items::query_items(&capture, &cat_query("貓", false, 0, 10))
            .await
            .unwrap();
        assert_eq!(trad_strict.total_count, 1);
        assert_eq!(
            sorted_names(trad_strict.items.into_iter().map(|r| r.name)),
            vec!["黑貓警長"]
        );
        let simp_strict = items::query_items(&capture, &cat_query("猫", false, 0, 10))
            .await
            .unwrap();
        assert_eq!(simp_strict.total_count, 2);
        assert_eq!(
            sorted_names(simp_strict.items.into_iter().map(|r| r.name)),
            sorted_names(["猫和老鼠", "龙猫"].into_iter().map(str::to_string))
        );

        // 9. Single-char Latin stays off the CJK/bigram GIN path.
        clear_search_statements(&capture).await;
        let _ = items::query_items(&capture, &cat_query("a", true, 0, 10))
            .await
            .unwrap();
        let stmts = capture_statements(capture.clone()).await;
        assert_eq!(stmts.len(), 1);
        assert!(!stmts[0].contains("linlang_search_cjk_unigrams("));
        assert!(!stmts[0].contains("linlang_search_bigrams("));

        // 10. Non-fast-path DISTINCT ON (global search including Episode) and uncollapsed shapes
        //     also compute exact single-pass totals and handle past-end pagination.
        clear_search_statements(&capture).await;
        let global_p1 = items::query_items(
            &capture,
            &ItemQuery {
                library_ids: Some(visible_libs.clone()),
                name_contains: Some("猫".into()),
                enable_chinese_search: true,
                collapse_media_versions: true,
                start_index: 0,
                limit: Some(1),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(global_p1.items.len(), 1);
        assert_eq!(global_p1.total_count, 4);
        assert_eq!(capture_statements(capture.clone()).await.len(), 1);
        let global_past_end = items::query_items(
            &capture,
            &ItemQuery {
                library_ids: Some(visible_libs.clone()),
                name_contains: Some("猫".into()),
                enable_chinese_search: true,
                collapse_media_versions: true,
                start_index: 100,
                limit: Some(10),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert!(global_past_end.items.is_empty());
        assert_eq!(global_past_end.total_count, 4);

        clear_search_statements(&capture).await;
        let raw_p1 = items::query_items(
            &capture,
            &ItemQuery {
                library_ids: Some(vec![movies_lib]),
                item_type: Some("Movie".into()),
                name_contains: Some("猫".into()),
                enable_chinese_search: true,
                collapse_media_versions: false,
                start_index: 0,
                limit: Some(1),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(raw_p1.items.len(), 1);
        assert_eq!(raw_p1.total_count, 2);
        assert_eq!(capture_statements(capture.clone()).await.len(), 1);
        let raw_past_end = items::query_items(
            &capture,
            &ItemQuery {
                library_ids: Some(vec![movies_lib]),
                item_type: Some("Movie".into()),
                name_contains: Some("猫".into()),
                enable_chinese_search: true,
                collapse_media_versions: false,
                start_index: 100,
                limit: Some(10),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert!(raw_past_end.items.is_empty());
        assert_eq!(raw_past_end.total_count, 2);
    })
    .await;
}

#[tokio::test]
#[ignore]
async fn test_http_cjk_unigram_search_pagination_and_traditional_matching() {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let (admin_id, token, _) = app
        .create_and_login_user(&pool, &format!("cjk_http_{suffix}"), true)
        .await;

    let lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("CjkHttpMixed_{suffix}"),
        "mixed",
        &json!([format!("/tmp/cjk_http_{suffix}")]),
        &json!({}),
    )
    .await
    .unwrap();

    for (title, fname) in [
        ("猫和老鼠", "tom_jerry.mkv"),
        ("黑貓警長", "black_cat.mkv"),
        ("蝙蝠侠：黑暗骑士", "batman.mkv"),
    ] {
        items::insert(
            &pool,
            &movie_insert(
                lib_id,
                title,
                format!("/tmp/cjk_http_{suffix}/{fname}"),
                json!([]),
                json!([]),
            ),
        )
        .await
        .unwrap();
    }
    items::insert(
        &pool,
        &MediaItemInsert {
            name: "龙猫".to_string(),
            sort_name: Some("龙猫".to_string()),
            item_type: "Series".to_string(),
            is_folder: true,
            is_synthetic: true,
            path: None,
            library_id: lib_id,
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let fetch_search = |term: &str, start: i64, limit: i64| {
        let req = app
            .get(&format!("/Users/{admin_id}/Items"))
            .header("X-Emby-Token", &token)
            .query(&[
                ("ParentId", lib_id.to_string()),
                ("IncludeItemTypes", "Movie,Series".to_string()),
                ("Recursive", "true".to_string()),
                ("SearchTerm", term.to_string()),
                ("StartIndex", start.to_string()),
                ("Limit", limit.to_string()),
            ]);
        async move {
            let resp = req.send().await.unwrap();
            assert_eq!(resp.status(), 200);
            resp.json::<serde_json::Value>().await.unwrap()
        }
    };

    let expected_titles = sorted_names(
        ["猫和老鼠", "龙猫", "黑貓警長"]
            .into_iter()
            .map(str::to_string),
    );

    let p1 = fetch_search("猫", 0, 1).await;
    assert_eq!(p1["TotalRecordCount"], 3);
    assert_eq!(p1["Items"].as_array().unwrap().len(), 1);

    let p2 = fetch_search("猫", 1, 1).await;
    assert_eq!(p2["TotalRecordCount"], 3);
    assert_eq!(p2["Items"].as_array().unwrap().len(), 1);
    assert_ne!(p2["Items"][0]["Id"], p1["Items"][0]["Id"]);

    let p3 = fetch_search("猫", 2, 1).await;
    assert_eq!(p3["TotalRecordCount"], 3);
    assert_eq!(p3["Items"].as_array().unwrap().len(), 1);

    let paged = sorted_names(
        [&p1, &p2, &p3]
            .into_iter()
            .map(|body| body["Items"][0]["Name"].as_str().unwrap().to_string()),
    );
    assert_eq!(paged, expected_titles);

    // Emby HTTP pagination contract: past-end empty pages report TotalRecordCount=0,
    // while Limit=0 count-only queries report the exact total count.
    let past_end = fetch_search("猫", 100, 10).await;
    assert_eq!(past_end["TotalRecordCount"], 0);
    assert!(past_end["Items"].as_array().unwrap().is_empty());

    let count_only = fetch_search("猫", 0, 0).await;
    assert_eq!(count_only["TotalRecordCount"], 3);
    assert!(count_only["Items"].as_array().unwrap().is_empty());

    let trad = fetch_search("貓", 0, 10).await;
    assert_eq!(trad["TotalRecordCount"], 3);
    let trad_names = sorted_names(
        trad["Items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["Name"].as_str().unwrap().to_string()),
    );
    assert_eq!(trad_names, expected_titles);
}

#[tokio::test]
#[ignore]
async fn test_lite_projection_pushdown_and_person_library_presence_read_model() {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let (admin_id, token, _) = app
        .create_and_login_user(&pool, &format!("lite_rm_{suffix}"), true)
        .await;

    let lib_a = emby_db::repo::libraries::insert(
        &pool,
        &format!("LiteLibA_{suffix}"),
        "movies",
        &json!([format!("/tmp/lite_a_{suffix}")]),
        &json!({}),
    )
    .await
    .unwrap();
    let lib_b = emby_db::repo::libraries::insert(
        &pool,
        &format!("LiteLibB_{suffix}"),
        "movies",
        &json!([format!("/tmp/lite_b_{suffix}")]),
        &json!({}),
    )
    .await
    .unwrap();

    // 1. Seed a movie with heavy JSONB columns + source-only RunTimeTicks
    let actor_a_key = format!("tmdb:lite-actor-a-{suffix}");
    let actor_a_name = format!("梁朝伟_{suffix}");
    let mut heavy_movie = movie_insert(
        lib_a,
        &format!("猫之报恩_{suffix}"),
        format!("/tmp/lite_a_{suffix}/cat_returns.strm"),
        json!([{"Index": 0, "Type": "Video", "Codec": "hevc", "BitRate": 15_000_000}]),
        json!([{"Id": actor_a_key, "Name": actor_a_name, "Type": "Actor"}]),
    );
    heavy_movie.overview = Some("Only when requested".into());
    heavy_movie.provider_ids = json!({"Tmdb":"12345"});
    heavy_movie.container = Some("strm".into());
    heavy_movie.media_sources = json!([{
        "Container": "mkv",
        "RunTimeTicks": 45_000_000_000_i64,
        "Bitrate": 15_000_000
    }]);
    heavy_movie.chapters = json!([{"StartPositionTicks": 0, "Name": "Intro"}]);
    let m_a_id = items::insert(&pool, &heavy_movie).await.unwrap();

    // 2. Reverse insert order (`people` inserted BEFORE `person_credits`) in lib_b,
    //    plus a case-insensitive duplicate display name under a second identity_key.
    let actor_b1_key = format!("tmdb:lite-actor-b1-{suffix}");
    let actor_b2_key = format!("imdb:lite-actor-b2-{suffix}");
    let actor_b_upper = format!("TONY LEUNG {suffix}");
    let actor_b_mixed = format!("Tony Leung {suffix}");
    for (ikey, nm) in [
        (&actor_b1_key, &actor_b_upper),
        (&actor_b2_key, &actor_b_mixed),
    ] {
        sqlx::query("INSERT INTO people (identity_key, name) VALUES ($1, $2)")
            .bind(ikey)
            .bind(nm)
            .execute(&pool)
            .await
            .unwrap();
    }
    let m_b_id = items::insert(
        &pool,
        &movie_insert(
            lib_b,
            &format!("机器猫_{suffix}"),
            format!("/tmp/lite_b_{suffix}/doraemon.mkv"),
            json!([]),
            json!([
                {"Id": actor_b1_key, "Name": actor_b_upper, "Type": "Actor"},
                {"Id": actor_b2_key, "Name": actor_b_mixed, "Type": "Actor"}
            ]),
        ),
    )
    .await
    .unwrap();

    // 3. Verify `ItemQuery { fields: items::MediaItemFields::BASIC }` omits wide JSONB columns while
    //    retaining trigger-maintained `run_time_ticks` across browse & search.
    for search_term in [None, Some("猫".to_string())] {
        let lite_rows = items::query_items(
            &pool,
            &ItemQuery {
                library_ids: Some(vec![lib_a]),
                item_types: Some(vec!["Movie".into(), "Series".into()]),
                name_contains: search_term.clone(),
                enable_chinese_search: true,
                collapse_media_versions: true,
                fields: items::MediaItemFields::BASIC,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(lite_rows.items.len(), 1);
        let r = &lite_rows.items[0];
        assert_eq!(r.id, m_a_id);
        assert_eq!(r.run_time_ticks, Some(45_000_000_000));
        assert_eq!(r.overview, None);
        assert_eq!(r.provider_ids, json!({}));
        assert_eq!(r.people, json!([]));
        assert_eq!(r.media_sources, json!([]));
        assert_eq!(r.media_streams, json!([]));
        assert_eq!(r.chapters, json!([]));
        assert_eq!(r.genres, json!([]));
        assert_eq!(r.studios, json!([]));
        assert_eq!(r.tags, json!([]));
    }

    // Trigger updates `run_time_ticks` when `media_sources` mutates.
    sqlx::query("UPDATE media_versions SET media_sources = $1 WHERE id = $2")
        .bind(json!([{"Container": "mkv", "RunTimeTicks": 52_000_000_000_i64}]))
        .bind(m_a_id)
        .execute(&pool)
        .await
        .unwrap();

    // HTTP lite browse/search vs explicit Fields=People,MediaSources,Genres parity:
    let http_lite: serde_json::Value = app
        .get_auth(
            &format!(
                "/Users/{admin_id}/Items?ParentId={lib_a}&IncludeItemTypes=Movie,Series&Recursive=true&SearchTerm=猫"
            ),
            &token,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(http_lite["Items"][0]["RunTimeTicks"], 52_000_000_000_i64);
    for key in [
        "ProviderIds",
        "Overview",
        "People",
        "MediaSources",
        "Chapters",
        "Genres",
    ] {
        assert!(http_lite["Items"][0].get(key).is_none(), "{key}");
    }
    for field in ["Overview", "ProviderIds", "Genres", "Chapters", "People"] {
        let result: serde_json::Value = app.get_auth(
            &format!("/Users/{admin_id}/Items?ParentId={lib_a}&IncludeItemTypes=Movie&Recursive=true&Fields={field}"),
            &token,
        ).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
        let item = &result["Items"][0];
        assert_eq!(item["Id"], m_a_id.to_string());
        for key in [
            "ProviderIds",
            "Overview",
            "People",
            "MediaSources",
            "Chapters",
            "Genres",
        ] {
            assert_eq!(
                item.get(key).is_some(),
                field == key,
                "{field} returned {item}"
            );
        }
        match field {
            "Overview" => assert_eq!(item[field], "Only when requested"),
            "ProviderIds" => assert_eq!(item[field]["Tmdb"], "12345"),
            "Genres" => assert_eq!(item[field], json!(["Sci-Fi", "Drama"])),
            "Chapters" => assert_eq!(item[field][0]["Name"], "Intro"),
            "People" => assert_eq!(item[field][0]["Name"], actor_a_name),
            _ => unreachable!(),
        }
    }

    let http_full: serde_json::Value = app
        .get_auth(
            &format!(
                "/Users/{admin_id}/Items?ParentId={lib_a}&IncludeItemTypes=Movie,Series&Recursive=true&SearchTerm=猫&Fields=People,MediaSources,Genres"
            ),
            &token,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(http_full["Items"][0]["People"].as_array().unwrap().len(), 1);
    assert_eq!(
        http_full["Items"][0]["MediaSources"][0]["RunTimeTicks"],
        52_000_000_000_i64
    );
    assert_eq!(http_full["Items"][0]["Genres"].as_array().unwrap().len(), 2);

    // Both the page and count use live, visible credits.
    let fast_person_count = async |libs: &[i64]| -> i64 {
        emby_db::repo::taxonomy::list_person_page_fast(&pool, libs, false, 0, 0, Default::default())
            .await
            .unwrap()
            .total_count
    };
    assert_eq!(fast_person_count(&[lib_a]).await, 1);
    assert_eq!(
        fast_person_count(&[lib_b]).await,
        2,
        "people with matching display names in lib_b retain separate IDs"
    );
    assert_eq!(fast_person_count(&[lib_a, lib_b]).await, 3);

    let mut tx = pool.begin().await.unwrap();
    let count_plan = explain_plan(
        &mut tx,
        &format!(
            "SELECT COUNT(*) FROM people p WHERE EXISTS (SELECT 1 FROM person_credits pc
             JOIN media_entities e ON e.id=pc.entity_id WHERE pc.person_id=p.id
             AND e.primary_version_id IS NOT NULL AND e.library_id=ANY(ARRAY[{lib_a},{lib_b}]::bigint[]))"
        ),
    ).await;
    assert!(
        count_plan.contains("person_credits") && count_plan.contains("media_entities"),
        "{count_plan}"
    );
    tx.rollback().await.unwrap();

    // Renaming one of the two people leaves the count unchanged.
    let renamed_b2 = format!("Maggie Cheung {suffix}");
    sqlx::query("UPDATE people SET name = $1 WHERE identity_key = $2")
        .bind(&renamed_b2)
        .bind(&actor_b2_key)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(fast_person_count(&[lib_b]).await, 2);

    // Removing the last film removes these names from the visible catalog.
    items::delete(&pool, m_b_id).await.unwrap();
    assert_eq!(fast_person_count(&[lib_b]).await, 0);

    // Two simultaneous first credits for one person must resolve to one profile.
    let race_actor_key = format!("tmdb:race-actor-{suffix}");
    let race_actor_name = format!("Concurrent Actor {suffix}");
    let insert = async |n| {
        let row = movie_insert(
            lib_b,
            &format!("RaceMovie{n}_{suffix}"),
            format!("/tmp/{suffix}/{n}.mkv"),
            json!([]),
            json!([{"Id":race_actor_key,"Name":race_actor_name,"Type":"Actor"}]),
        );
        items::insert_with_status(&pool, &row).await.unwrap().1
    };
    let (race_ent_1, race_ent_2) = tokio::join!(insert(1), insert(2));
    let credits: (i64, i64) = sqlx::query_as(
        "SELECT count(*),count(DISTINCT person_id) FROM person_credits WHERE entity_id=ANY($1)",
    )
    .bind(vec![race_ent_1, race_ent_2])
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(credits, (2, 1));

    assert_eq!(
        fast_person_count(&[lib_b]).await,
        1,
        "concurrent people + person_credits insert must never drop presence count"
    );
    let (_, people_total_before) = emby_db::repo::people::people_page(
        &pool,
        &[lib_b],
        VisibilityPolicy::default(),
        None,
        None,
        true,
        false,
        false,
        false,
        0,
        10,
        true,
        None,
    )
    .await
    .unwrap();
    assert_eq!(people_total_before, 1);

    // Both independent deletes may be in flight together. Readers observe
    // a visible credit until the last transaction commits.
    let remove = async |entity| {
        let mut tx = pool.begin().await.unwrap();
        sqlx::query("DELETE FROM media_entities WHERE id=$1")
            .bind(entity)
            .execute(&mut *tx)
            .await
            .unwrap();
        tx
    };
    let (tx1, tx2) = tokio::join!(remove(race_ent_1), remove(race_ent_2));
    tx1.commit().await.unwrap();
    assert_eq!(fast_person_count(&[lib_b]).await, 1);
    tx2.commit().await.unwrap();
    let remaining: i64 =
        sqlx::query_scalar("SELECT count(*) FROM person_credits WHERE entity_id=ANY($1)")
            .bind(vec![race_ent_1, race_ent_2])
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(remaining, 0);
    assert_eq!(fast_person_count(&[lib_b]).await, 0);
    let (_, people_total_after) = emby_db::repo::people::people_page(
        &pool,
        &[lib_b],
        VisibilityPolicy::default(),
        None,
        None,
        true,
        false,
        false,
        false,
        0,
        10,
        true,
        None,
    )
    .await
    .unwrap();
    assert_eq!(people_total_after, 0);
    let _ = sqlx::query("DELETE FROM people WHERE identity_key = $1")
        .bind(&race_actor_key)
        .execute(&pool)
        .await;

    // 5. Maintenance ANALYZE freshness gate: after running ANALYZE once, immediate re-check skips.
    let op = emby_db::repo::activity::LockFreeMaintenanceOp::AnalyzeImages;
    let mut pass = emby_db::repo::activity::MaintenancePass::open(&pool)
        .await
        .unwrap();
    let plan = pass.plan(&[op]).await.unwrap();
    let _ = pass.execute(&plan, op).await.unwrap();
    drop(pass);
    sqlx::query("SELECT pg_stat_clear_snapshot()")
        .execute(&pool)
        .await
        .unwrap();
    let should_rerun = emby_db::repo::activity::should_run_lock_free_maintenance_op(&pool, op)
        .await
        .unwrap();
    assert!(
        !should_rerun,
        "freshly analyzed table with <1000 modified rows must skip redundant ANALYZE"
    );

    // Cleanup
    let _ = emby_db::repo::libraries::delete(&pool, lib_a).await;
    let _ = emby_db::repo::libraries::delete(&pool, lib_b).await;
    for ikey in [&actor_a_key, &actor_b1_key, &actor_b2_key] {
        let _ = sqlx::query("DELETE FROM people WHERE identity_key = $1")
            .bind(ikey)
            .execute(&pool)
            .await;
    }
    let _ = emby_db::repo::users::delete(&pool, admin_id).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn library_date_created_desc_deep_offset_uses_covering_index_only_scan() {
    use sqlx::{Executor, Row};

    with_isolated_planner_db(|pool, capture| async move {
        let suffix = Uuid::new_v4().simple().to_string();
        let lib_id: i64 = sqlx::query_scalar(
            "INSERT INTO libraries (name, type) VALUES ($1, 'movies') RETURNING id",
        )
        .bind(format!("DeepDateCreated_{suffix}"))
        .fetch_one(&pool)
        .await
        .unwrap();
        let other_lib_id: i64 = sqlx::query_scalar(
            "INSERT INTO libraries (name, type) VALUES ($1, 'movies') RETURNING id",
        )
        .bind(format!("DeepDateCreatedOther_{suffix}"))
        .fetch_one(&pool)
        .await
        .unwrap();

        let padding_overview = "宽字段简介".repeat(120);
        for idx in 0..80_i64 {
            let mut ins = movie_insert(
                lib_id,
                &format!("Movie {idx:03}"),
                format!("/tmp/deep_created_{suffix}/m_{idx:03}.mkv"),
                json!([]),
                json!([]),
            );
            ins.overview = Some(padding_overview.clone());
            ins.date_created = chrono::Utc::now() - chrono::Duration::minutes(idx);
            items::insert(&pool, &ins).await.unwrap();
        }
        for idx in 0..160_i64 {
            let mut ins = movie_insert(
                other_lib_id,
                &format!("Other Movie {idx:03}"),
                format!("/tmp/deep_created_other_{suffix}/m_{idx:03}.mkv"),
                json!([]),
                json!([]),
            );
            ins.overview = Some(padding_overview.clone());
            ins.date_created = chrono::Utc::now() - chrono::Duration::minutes(idx);
            items::insert(&pool, &ins).await.unwrap();
        }

        pool.execute("VACUUM (ANALYZE) media_entities, media_versions")
            .await
            .unwrap();

        clear_search_statements(&capture).await;
        let deep_query = ItemQuery {
            library_ids: Some(vec![lib_id]),
            item_types: Some(vec!["Movie".into()]),
            sort_by: Some("DateCreated".into()),
            sort_order: Some("Descending".into()),
            collapse_media_versions: true,
            fields: items::MediaItemFields::BASIC,
            skip_total_count: true,
            start_index: 40,
            limit: Some(10),
            ..Default::default()
        };
        let _ = items::query_items(&capture, &deep_query).await.unwrap();
        let statements: Vec<String> = sqlx::query_scalar(
            "SELECT statement FROM pg_prepared_statements
             WHERE statement LIKE '%catalog_entries%'
               AND statement NOT LIKE '%pg_prepared_statements%'",
        )
        .fetch_all(&capture)
        .await
        .unwrap();
        assert_eq!(statements.len(), 1, "expected 1 SQL statement: {statements:#?}");

        let mut tx = pool.begin().await.unwrap();
        sqlx::query("SET LOCAL enable_seqscan = off")
            .execute(&mut *tx)
            .await
            .unwrap();
        let plan_row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, SUMMARY OFF, FORMAT JSON) {}",
            statements[0]
        )))
        .bind(lib_id)
        .bind(10_i64)
        .bind(40_i64)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        let plan_json: serde_json::Value = plan_row.get(0);
        tx.rollback().await.unwrap();

        fn flatten_nodes<'a>(node: &'a serde_json::Value, out: &mut Vec<&'a serde_json::Value>) {
            out.push(node);
            if let Some(plans) = node.get("Plans").and_then(|v| v.as_array()) {
                for child in plans {
                    flatten_nodes(child, out);
                }
            }
        }
        let mut nodes = Vec::new();
        flatten_nodes(&plan_json[0]["Plan"], &mut nodes);

        let limit_node = nodes
            .iter()
            .copied()
            .find(|n| n["Node Type"].as_str() == Some("Limit"))
            .unwrap_or_else(|| panic!("expected inner pagination Limit node:\n{plan_json:#}"));
        let mut limit_subtree = Vec::new();
        flatten_nodes(limit_node, &mut limit_subtree);

        let used_covering_created_ios = limit_subtree.iter().any(|n| {
            n["Node Type"].as_str() == Some("Index Only Scan")
                && n["Index Name"].as_str() == Some("media_entities_library_type_created_idx")
                && n["Heap Fetches"].as_f64() == Some(0.0)
                && n["Actual Rows"].as_f64() == Some(50.0)
        });
        assert!(
            used_covering_created_ios,
            "DateCreated DESC deep offset must early-stop at 50 rows via Index Only Scan (0 heap fetches) on media_entities_library_type_created_idx:\n{plan_json:#}"
        );
        let has_inner_sort = limit_subtree
            .iter()
            .any(|n| n["Node Type"].as_str() == Some("Sort"));
        assert!(
            !has_inner_sort,
            "DateCreated DESC inner pagination Limit must stream in index order without any Sort node:\n{plan_json:#}"
        );
    })
    .await;
}

/// A credit can refer to an existing person by either identity or provider.
/// Both probes must stay selective as the number of unrelated people grows.
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn test_pg19_identity_lookup_matches_known_person_or_provider() {
    use emby_db::repo::people::{self, PersonStub};
    use sqlx::Row;
    with_isolated_planner_db(|pool, capture| async move {
        sqlx::raw_sql(
            "WITH actors AS (
                INSERT INTO people (identity_key,name)
                SELECT 'known-' || n, 'Cast ' || n FROM generate_series(1, 20000) n
                RETURNING id, identity_key
             )
             INSERT INTO person_provider_ids (person_id,provider,external_id)
             SELECT id, 'tmdb', substr(identity_key,7) FROM actors;
             ANALYZE people;
             ANALYZE person_provider_ids",
        )
        .execute(&pool)
        .await
        .unwrap();
        let mut stubs = [PersonStub {
            identity_key: "imported".into(),
            name: "Cast 2".into(),
            provider_ids: json!({"Tmdb":"2"}),
            image_url: None,
        }];
        people::upsert_import_stubs(&capture, &mut stubs)
            .await
            .unwrap();
        assert_eq!(stubs[0].identity_key, "known-2");
        let sql: String = sqlx::query_scalar(
            "SELECT statement FROM pg_prepared_statements
             WHERE statement LIKE 'SELECT p.identity_key, b.provider, b.external_id FROM people%'",
        )
        .fetch_one(&capture)
        .await
        .unwrap();
        // One identity-only hit, one provider-only hit, one overlapping hit.
        let keys = vec!["known-1".to_owned(), "known-3".to_owned()];
        let providers = vec!["tmdb".to_owned(); 2];
        let ids = vec!["2".to_owned(), "3".to_owned()];
        let mut found: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql.clone()))
            .bind(&keys)
            .bind(&providers)
            .bind(&ids)
            .fetch_all(&pool)
            .await
            .unwrap();
        found.sort();
        assert_eq!(found, ["known-1", "known-2", "known-3"]);
        let plan: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, COSTS OFF, FORMAT JSON) {sql}"
        )))
        .bind(&keys)
        .bind(&providers)
        .bind(&ids)
        .fetch_one(&pool)
        .await
        .unwrap();
        crate::common::report_query_plan("Credit person identities", &sql, &plan);
        let (nodes, indexes) = collect_explain_json_nodes_and_indexes(&plan);
        assert!(
            !nodes.iter().any(|node| node.contains("Seq Scan")),
            "{plan}"
        );
        for name in [
            "people_identity_key_key",
            "person_provider_ids_pkey",
            "person_provider_ids_person_id_provider_key",
        ] {
            assert!(indexes.iter().any(|i| i == name), "{plan}");
        }
        let generic: serde_json::Value = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "EXPLAIN (GENERIC_PLAN, COSTS OFF, FORMAT JSON) {sql}"
        )))
        .fetch_one(&pool)
        .await
        .unwrap()
        .get(0);
        assert!(!generic.to_string().contains("Seq Scan"), "{generic}");
    })
    .await;
}
