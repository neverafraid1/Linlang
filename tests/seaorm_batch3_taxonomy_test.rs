//! PostgreSQL regressions for scoped taxonomy reads and the shared person count rollup.

use crate::common::{empty_media_insert, insert_test_library, test_database_url};
use anyhow::Result;
use emby_db::repo::{
    items,
    taxonomy::{self, DictionaryKind, TaxonomyKind},
};
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;

enum Locale {
    Default,
    Turkish,
}

// The dirty marker and the case-insensitive genre namespace are database-wide.
// Run each fixture independently and clean up even if an assertion panics.
async fn with_taxonomy_db<F>(
    locale: Locale,
    check: impl FnOnce(PgPool) -> F + Send + 'static,
) -> Result<()>
where
    F: Future<Output = Result<()>> + Send,
{
    let admin = emby_db::pool::create_pool(&test_database_url(), 1).await?;
    let name = format!("linlang_b3_t3_{}_test", Uuid::new_v4().simple());
    let locale_options = match locale {
        Locale::Default => "",
        Locale::Turkish => " TEMPLATE template0 LOCALE_PROVIDER icu ICU_LOCALE 'tr-TR'",
    };
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE DATABASE {name}{locale_options}"
    )))
    .execute(&admin)
    .await?;
    let options = admin.connect_options().as_ref().clone().database(&name);
    let result = tokio::spawn(async move {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await?;
        emby_db::pool::run_migrations(&pool).await?;
        check(pool).await
    })
    .await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE {name} WITH (FORCE)"
    )))
    .execute(&admin)
    .await?;
    result?
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn genre_taxonomy_crud_and_scoped_facets_prefixes_ratings_dictionaries() -> Result<()> {
    with_taxonomy_db(Locale::Default, check_facets).await
}

async fn check_genre_rows(pool: &PgPool) -> Result<()> {
    let rows =
        taxonomy::ensure_genre_rows(pool, &[" Drama ".into(), "Action".into(), "drama".into()])
            .await?;
    assert_eq!(
        rows.iter().map(|r| r.name.as_str()).collect::<Vec<_>>(),
        ["Drama", "Action", "Drama"]
    );
    let id = rows[0].id;
    assert_eq!(rows[2].id, id);
    assert_ne!(rows[1].id, id);
    let again = taxonomy::ensure_genre_rows(pool, &["DRAMA".into()]).await?;
    assert_eq!(again[0].id, id);
    assert_eq!(again[0].created_at, rows[0].created_at);
    assert_eq!(
        taxonomy::get_genre_names_by_ids(pool, &[id, id, -1]).await?,
        ["Drama"]
    );
    assert!(taxonomy::get_genre_by_id(pool, -1).await?.is_none());
    taxonomy::clear_genre_auto_primary(pool, id).await?;
    let updated = taxonomy::get_genre_by_id(pool, id).await?.unwrap();
    assert_eq!(updated.name, "Drama");
    assert_eq!(updated.created_at, rows[0].created_at);
    assert!(updated.date_modified > rows[0].date_modified);
    Ok(())
}

async fn seed_facets(pool: &PgPool, library: i64) -> Result<Vec<i64>> {
    let mut scope = Vec::new();
    for (name, rating, tag) in [
        ("Alpha", "PG", "Family"),
        ("9 Lives", "G", "Other"),
        ("Restricted", "R", "Family"),
        ("Unscoped", "G", "Family"),
    ] {
        let mut item = empty_media_insert(name.into(), "Movie", library);
        item.path = Some(format!("/media/{name}.mkv"));
        item.official_rating = Some(rating.into());
        item.tags = json!([tag]);
        item.genres = json!([format!("{name} Genre")]);
        item.studios = json!([{"Name": format!("{name} Studio")}]);
        item.people = json!([{"Id":name, "Name":format!("{name} Actor"), "Type":"Actor"}]);
        item.production_year = Some(1999);
        item.container = Some("hidden".into());
        item.video_codec = Some("hidden".into());
        item.media_streams = json!([
            {"Type":"Video", "Codec":"hidden", "VideoRange":"SDR"},
            {"Type":"Subtitle", "Language":"fr", "Codec":"srt"}
        ]);
        if name == "Alpha" {
            item.genres = json!([" Drama ", {"Name":"drama"}, null]);
            item.studios = json!([{"name":" Studio "}, "studio"]);
            item.tags = json!(["Family", " Fun ", ""]);
            item.production_year = Some(2024);
            item.container = Some("mkv, mp4;mov|mkv".into());
            item.video_codec = Some("hevc".into());
            item.media_streams = json!([
                {"Type":"Video", "Codec":"av1", "ExtendedVideoType":"HDR10", "VideoRange":"SDR"},
                {"StreamType":"Video", "VideoRangeType":"DolbyVision"},
                {"Type":"video", "VideoRange":"HLG"},
                {"Type":"Audio", "Language":"en", "Codec":"aac"},
                {"StreamType":"Subtitle", "Language":"zh", "Codec":" ass "}
            ]);
        }
        let (_, entity_id, _) = items::insert_with_status(pool, &item).await?;
        if name != "Unscoped" {
            scope.push(entity_id);
        }
    }
    sqlx::query(
        "INSERT INTO people (identity_key, name, search_text)
         VALUES ('Alpha', 'Canonical Actor', 'canonical actor')",
    )
    .execute(pool)
    .await?;
    Ok(scope)
}

async fn check_facets(pool: PgPool) -> Result<()> {
    check_genre_rows(&pool).await?;
    let library = insert_test_library(&pool, "Facets", "movies").await;
    let scope = seed_facets(&pool, library).await?;
    sqlx::query("SET plan_cache_mode = force_generic_plan")
        .execute(&pool)
        .await?;
    let libraries = &[library];
    let types = &["Movie"];
    let include = &["movie".to_owned()];
    let tags = &[" FAMILY ".to_owned()];
    for (kind, allowed, other) in [
        (TaxonomyKind::Genres, "Drama", "9 Lives Genre"),
        (TaxonomyKind::Studios, "Studio", "9 Lives Studio"),
        (TaxonomyKind::People, "Alpha Actor", "9 Lives Actor"),
    ] {
        for (inclusive, expected, hidden) in [(true, allowed, other), (false, other, allowed)] {
            let values = taxonomy::list_values_scoped(
                &pool,
                kind,
                types,
                libraries,
                Some(include),
                Some(library),
                true,
                Some(5),
                Some(tags),
                inclusive,
                Some(&scope),
            )
            .await?;
            assert_eq!(values, [expected], "{kind:?}, inclusive={inclusive}");
            for (requested, visible) in [(expected, Some(expected)), (hidden, None)] {
                let found = taxonomy::find_visible_value_scoped(
                    &pool,
                    kind,
                    libraries,
                    types,
                    Some(include),
                    Some(library),
                    true,
                    &requested.to_lowercase(),
                    Some(5),
                    Some(tags),
                    inclusive,
                    Some(&scope),
                )
                .await?;
                assert_eq!(found.as_ref().map(|(name, _)| name.as_str()), visible);
            }
        }
    }
    let canonical = taxonomy::find_visible_value_scoped(
        &pool,
        TaxonomyKind::People,
        libraries,
        types,
        None,
        None,
        true,
        " canonical ACTOR ",
        Some(5),
        Some(tags),
        true,
        Some(&scope),
    )
    .await?;
    assert_eq!(canonical.unwrap().0, "Canonical Actor");
    for (offset, expected) in [(0, Some("Alpha Actor")), (1, None)] {
        let page = taxonomy::list_person_page_scoped(
            &pool,
            types,
            libraries,
            None,
            None,
            true,
            Some(5),
            Some(tags),
            true,
            Some(&scope),
            Some("canonical"),
            false,
            false,
            offset,
            1,
        )
        .await?;
        assert_eq!(page, [(expected.map(str::to_owned), 1)]);
    }

    for (inclusive, rating) in [(true, "PG"), (false, "G")] {
        let ratings = taxonomy::list_official_ratings_scoped(
            &pool,
            libraries,
            Some(include),
            Some(library),
            false,
            Some(5),
            Some(tags),
            inclusive,
            Some(&scope),
        )
        .await?;
        assert_eq!(ratings, [rating]);
    }
    for (pinyin, expected) in [(false, ["9", "A"]), (true, ["#", "A"])] {
        let prefixes = taxonomy::list_name_prefixes_scoped(
            &pool,
            libraries,
            Some(include),
            Some(library),
            true,
            pinyin,
            Some(5),
            None,
            false,
            Some(&scope),
        )
        .await?;
        assert_eq!(prefixes, expected);
    }
    for (kind, expected) in [
        (DictionaryKind::Tags, vec!["Family", "Fun"]),
        (DictionaryKind::Years, vec!["2024"]),
        (DictionaryKind::Containers, vec!["mkv", "mov", "mp4"]),
        (DictionaryKind::VideoCodecs, vec!["av1", "hevc"]),
        (DictionaryKind::SubtitleCodecs, vec!["ass"]),
        (DictionaryKind::StreamLanguages, vec!["en", "zh"]),
        (
            DictionaryKind::ExtendedVideoTypes,
            vec!["DolbyVision", "HDR10", "HLG"],
        ),
    ] {
        let mut values = taxonomy::list_dictionary_values_scoped(
            &pool,
            kind,
            types,
            libraries,
            Some(include),
            Some(library),
            true,
            Some(5),
            Some(tags),
            true,
            Some(&scope),
        )
        .await?;
        values.sort();
        assert_eq!(values, expected, "{kind:?}");
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL with ICU"]
async fn fast_person_pages_deduplicate_turkish_dotless_i_before_paging() -> Result<()> {
    with_taxonomy_db(Locale::Turkish, |pool| async move {
        let library = insert_test_library(&pool, "Turkish", "movies").await;
        sqlx::query("INSERT INTO people (identity_key, name) VALUES ('a', 'Irmak'), ('b', 'ırmak')")
            .execute(&pool)
            .await?;
        sqlx::query(
            r#"INSERT INTO media_entities (library_id, name, type, people)
               VALUES ($1, 'Movie', 'Movie', '[{"Id":"a","Name":"Irmak"},{"Id":"b","Name":"ırmak"}]')"#,
        )
        .bind(library)
        .execute(&pool)
        .await?;

        // Turkish LOWER maps both names to ırmak. Only 'b' has a matching sort key,
        // while hydration must still choose the lowest visible identity key 'a'.
        let libraries = &[library];
        assert_eq!(taxonomy::count_person_taxonomy_fast(&pool, libraries).await?, 1);
        for descending in [false, true] {
            let names = taxonomy::list_person_page_fast(&pool, libraries, descending, 0, 2).await?;
            assert_eq!(names, ["ırmak"]);
            let rows =
                taxonomy::list_person_rows_page_fast(&pool, libraries, descending, 0, 2).await?;
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].identity_key, "a");
            assert!(
                taxonomy::list_person_page_fast(&pool, libraries, descending, 1, 1)
                    .await?
                    .is_empty()
            );
            assert!(
                taxonomy::list_person_rows_page_fast(&pool, libraries, descending, 1, 1)
                    .await?
                    .is_empty()
            );
        }
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires PostgreSQL with ICU"]
async fn fast_person_pages_keep_distinct_turkish_names_with_the_same_ascii_sort_key() -> Result<()>
{
    with_taxonomy_db(Locale::Turkish, |pool| async move {
        let library = insert_test_library(&pool, "Turkish collisions", "movies").await;
        sqlx::query("INSERT INTO people (identity_key, name) VALUES ('a', 'Irmak'), ('b', 'irmak')")
            .execute(&pool)
            .await?;
        sqlx::query(
            r#"INSERT INTO media_entities (library_id, name, type, people)
               VALUES ($1, 'Movie', 'Movie', '[{"Id":"a","Name":"Irmak"},{"Id":"b","Name":"irmak"}]')"#,
        )
        .bind(library)
        .execute(&pool)
        .await?;

        let libraries = &[library];
        assert_eq!(taxonomy::count_person_taxonomy_fast(&pool, libraries).await?, 2);
        for (descending, expected) in [
            (false, [("a", "Irmak"), ("b", "irmak")]),
            (true, [("b", "irmak"), ("a", "Irmak")]),
        ] {
            for (start, (key, name)) in expected.into_iter().enumerate() {
                let names = taxonomy::list_person_page_fast(&pool, libraries, descending, start as i64, 1).await?;
                let rows = taxonomy::list_person_rows_page_fast(&pool, libraries, descending, start as i64, 1).await?;
                assert_eq!(names, [name]);
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].identity_key, key);
            }
        }
        items::refresh_library_item_counts(&pool, library).await?;
        assert_eq!(taxonomy::count_person_taxonomy_fast(&pool, libraries).await?, 2);
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn fast_person_taxonomy_rollup_clean_vs_dirty_and_ascii_sort_page() -> Result<()> {
    with_taxonomy_db(Locale::Default, check_person_rollup).await
}

async fn check_person_rollup(pool: PgPool) -> Result<()> {
    let a = insert_test_library(&pool, "A", "movies").await;
    let b = insert_test_library(&pool, "B", "movies").await;
    let libraries = &[a, b];
    sqlx::query(
        "INSERT INTO people (identity_key, name) VALUES
         ('a1','Alice'), ('b1','alice'), ('a2','bravo'), ('b2','Charlie'), ('new','Delta')",
    )
    .execute(&pool)
    .await?;
    let first: i64 = sqlx::query_scalar(
        r#"INSERT INTO media_entities (library_id, name, type, people)
           VALUES ($1, 'First', 'Movie', '[{"Id":"a1","Name":"Alice"},{"Id":"a2","Name":"bravo"}]')
           RETURNING id"#,
    )
    .bind(a)
    .fetch_one(&pool)
    .await?;
    sqlx::query(
        r#"INSERT INTO media_entities (library_id, name, type, people)
           VALUES ($1, 'Second', 'Movie', '[{"Id":"b1","Name":"alice"},{"Id":"b2","Name":"Charlie"}]')"#,
    )
    .bind(b)
    .execute(&pool)
    .await?;
    items::refresh_library_item_counts(&pool, a).await?;
    let dirty = || {
        sqlx::query_scalar::<_, bool>("SELECT EXISTS (SELECT 1 FROM person_count_dirty)")
            .fetch_one(&pool)
    };
    assert!(!dirty().await?);
    let shared: i64 = sqlx::query_scalar(
        "SELECT name_count FROM person_library_set_counts WHERE library_ids = $1",
    )
    .bind(libraries.as_slice())
    .fetch_one(&pool)
    .await?;
    assert_eq!(shared, 1);
    assert_eq!(
        taxonomy::count_person_taxonomy_fast(&pool, libraries).await?,
        3
    );
    assert_eq!(taxonomy::count_person_taxonomy_fast(&pool, &[a]).await?, 2);
    for (descending, keys, names) in [
        (false, ["a1", "a2", "b2"], ["Alice", "bravo", "Charlie"]),
        (true, ["b2", "a2", "a1"], ["Charlie", "bravo", "alice"]),
    ] {
        let rows =
            taxonomy::list_person_rows_page_fast(&pool, libraries, descending, 0, 10).await?;
        assert_eq!(
            rows.iter()
                .map(|r| r.identity_key.as_str())
                .collect::<Vec<_>>(),
            keys
        );
        assert_eq!(
            taxonomy::list_person_page_fast(&pool, libraries, descending, 0, 10).await?,
            names
        );
        assert_eq!(
            taxonomy::list_person_page_fast(&pool, libraries, descending, 1, 1).await?,
            ["bravo"]
        );
    }
    // Delta already exists. Only the credit mutation can invalidate the clean buckets.
    sqlx::query(
        "INSERT INTO person_credits (entity_id, library_id, identity_key, name, person_type, sort_order)
         VALUES ($1, $2, 'new', 'Delta', 'Actor', 2)",
    )
    .bind(first)
    .bind(a)
    .execute(&pool)
    .await?;
    assert!(dirty().await?);
    assert_eq!(
        taxonomy::count_person_taxonomy_fast(&pool, libraries).await?,
        4
    );
    assert_eq!(taxonomy::count_person_taxonomy_fast(&pool, &[b]).await?, 2);
    check_person_row_plans(&pool, a, first).await
}

// The existing credits plan test checks the name-only page. Exercise the
// MATERIALIZED page with canonical row hydration on the same connection too.
async fn check_person_row_plans(pool: &PgPool, library: i64, entity: i64) -> Result<()> {
    sqlx::query(
        "WITH actors AS (
             INSERT INTO people (identity_key, name, overview)
             SELECT 'extra-' || i, 'Extra ' || i, repeat('biography ', 60)
               FROM generate_series(1, 2000) AS g(i)
             RETURNING identity_key, name
         )
         INSERT INTO person_credits (entity_id, library_id, identity_key, name, person_type, sort_order)
         SELECT $1, $2, identity_key, name, 'Actor', 3 FROM actors",
    )
    .bind(entity)
    .bind(library)
    .execute(pool)
    .await?;
    sqlx::query("VACUUM (ANALYZE) people, person_credits")
        .execute(pool)
        .await?;
    let pages: Vec<String> = sqlx::query_scalar(
        "SELECT statement FROM pg_prepared_statements
          WHERE statement LIKE 'WITH page AS MATERIALIZED%FROM people p%'",
    )
    .fetch_all(pool)
    .await?;
    assert_eq!(pages.len(), 2, "both ASC and DESC should be prepared");
    for sql in pages {
        let plan = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
            "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) {sql}"
        )))
        .bind(vec![library])
        .bind(0_i64)
        .bind(20_i64)
        .fetch_all(pool)
        .await?
        .join("\n");
        assert!(plan.contains("people_ascii_sort_name_idx"), "{plan}");
        assert!(
            plan.contains("person_credits_identity_library_idx"),
            "{plan}"
        );
        assert!(!plan.contains("media_entities"), "{plan}");
    }
    Ok(())
}
