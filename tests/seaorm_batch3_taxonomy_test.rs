//! PostgreSQL regressions for scoped taxonomy reads and live person counts.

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

// The case-insensitive genre namespace is database-wide.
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
    let sequence = || {
        sqlx::query_scalar::<_, i64>("SELECT last_value FROM emby_public_media_id_seq")
            .fetch_one(pool)
    };
    let before = sequence().await?;
    let again = taxonomy::ensure_genre_rows(pool, &["DRAMA".into()]).await?;
    assert_eq!(
        sequence().await?,
        before,
        "a genre read must not allocate another ID"
    );
    assert_eq!(again[0].id, id);
    assert_eq!(again[0].created_at, rows[0].created_at);
    assert_eq!(
        taxonomy::get_genre_names_by_ids(pool, &[id, id, -1]).await?,
        [(id, "Drama".to_owned())]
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
        "UPDATE people SET name = 'Canonical Actor', search_text = 'canonical actor' WHERE identity_key = 'Alpha'",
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
    let second = insert_test_library(&pool, "Other studios", "movies").await;
    let mut other = empty_media_insert("Elsewhere".into(), "Movie", second);
    other.path = Some("/media/other/elsewhere.mkv".into());
    other.studios = json!(["Elsewhere"]);
    other.tags = json!(["Family"]);
    other.official_rating = Some("PG".into());
    items::insert(&pool, &other).await?;
    let mut spellings = taxonomy::visible_facet_spellings(
        &pool,
        TaxonomyKind::Studios,
        types,
        &[library, second],
        Some((library, true)),
        emby_db::repo::VisibilityPolicy {
            parental_rating_limit: Some(5),
            blocked_tags: Some(tags),
            tag_blocking_mode_inclusive: true,
            ..Default::default()
        },
    )
    .await?;
    spellings.sort();
    assert_eq!(spellings, ["Studio", "Unscoped Studio", "studio"]);
    let scoped_policy = |inclusive| emby_db::repo::VisibilityPolicy {
        parental_rating_limit: Some(5),
        blocked_tags: Some(tags),
        tag_blocking_mode_inclusive: inclusive,
        ..Default::default()
    };
    let make_scope = |include_item_types, parent_id, recursive, policy| taxonomy::TaxonomyScope {
        visible_library_ids: libraries,
        include_item_types,
        parent_id,
        recursive,
        policy,
        entity_scope: taxonomy::EntityScope::EntityIds(&scope),
    };
    for (kind, allowed, other) in [
        (TaxonomyKind::Genres, "Drama", "9 Lives Genre"),
        (TaxonomyKind::Studios, "Studio", "9 Lives Studio"),
        (TaxonomyKind::People, "Alpha Actor", "9 Lives Actor"),
    ] {
        for (inclusive, expected, hidden) in [(true, allowed, other), (false, other, allowed)] {
            let facet_scope =
                make_scope(Some(include), Some(library), true, scoped_policy(inclusive));
            let values = facet_scope
                .list_values(&pool, kind, types, Default::default())
                .await?;
            assert_eq!(values, [expected], "{kind:?}, inclusive={inclusive}");
            for (requested, visible) in [(expected, Some(expected)), (hidden, None)] {
                let found = facet_scope
                    .find_visible_value(&pool, kind, types, &requested.to_lowercase())
                    .await?;
                assert_eq!(found.as_ref().map(|value| value.name.as_str()), visible);
            }
        }
    }
    let unscoped_inclusive = make_scope(None, None, true, scoped_policy(true));
    let canonical = unscoped_inclusive
        .find_visible_value(&pool, TaxonomyKind::People, types, " canonical ACTOR ")
        .await?;
    let canonical = canonical.unwrap();
    assert_eq!(canonical.name, "Canonical Actor");
    assert_eq!(canonical.person.unwrap().identity_key, "Alpha");
    for (offset, expected) in [(0, Some("Canonical Actor")), (1, None)] {
        let page = unscoped_inclusive
            .list_person_page(
                &pool,
                types,
                taxonomy::PersonPageQuery {
                    search: Some("canonical"),
                    enable_chinese_search: false,
                    descending: false,
                    by_date: false,
                    favorite: None,
                    start: offset,
                    limit: 1,
                    fields: Default::default(),
                    ids: Default::default(),
                },
            )
            .await?;
        assert_eq!(page.total_count, 1);
        assert_eq!(page.items.len(), usize::from(expected.is_some()));
        assert_eq!(page.items.first().map(|row| row.name.as_str()), expected);
    }

    for (inclusive, rating) in [(true, "PG"), (false, "G")] {
        let ratings = make_scope(
            Some(include),
            Some(library),
            false,
            scoped_policy(inclusive),
        )
        .list_official_ratings(&pool)
        .await?;
        assert_eq!(ratings, [rating]);
    }
    for (pinyin, expected) in [(false, ["9", "A"]), (true, ["#", "A"])] {
        let prefixes = make_scope(
            Some(include),
            Some(library),
            true,
            emby_db::repo::VisibilityPolicy {
                parental_rating_limit: Some(5),
                ..Default::default()
            },
        )
        .list_name_prefixes(&pool, pinyin)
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
        let mut values = make_scope(Some(include), Some(library), true, scoped_policy(true))
            .list_dictionary_values(&pool, kind, types)
            .await?;
        values.sort();
        assert_eq!(values, expected, "{kind:?}");
    }
    // The values shown by the filter bar must select the title that supplied
    // them, including stream-only codecs and compound container names.
    let mut query = items::ItemQuery {
        library_id: Some(library),
        studios: Some(vec!["STUDIO".into()]),
        tags: Some(vec!["fun".into()]),
        containers: Some(vec!["MOV".into()]),
        video_codecs: Some(vec!["AV1".into()]),
        subtitle_codecs: Some(vec!["ass".into()]),
        ..Default::default()
    };
    let page = items::query_items(&pool, &query).await?;
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].name, "Alpha");
    query.video_codecs = Some(vec!["aac".into()]);
    assert!(items::query_items(&pool, &query).await?.items.is_empty());
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL with ICU"]
async fn fast_person_pages_keep_distinct_ids_with_equal_turkish_names() -> Result<()> {
    with_taxonomy_db(Locale::Turkish, |pool| async move {
        let library = insert_test_library(&pool, "Turkish", "movies").await;
        let mut film = empty_media_insert("Film".into(), "Movie", library);
        film.people = json!([{"Id":"a","Name":"Irmak"},{"Id":"b","Name":"ırmak"}]);
        items::insert(&pool, &film).await?;

        // Turkish LOWER maps both names to ırmak, but they belong to two people.
        let libraries = &[library];
        assert_eq!(
            taxonomy::list_person_page_fast(&pool, libraries, false, 0, 0, Default::default())
                .await?
                .total_count,
            2
        );
        for (descending, expected) in [
            (false, [("a", "Irmak"), ("b", "ırmak")]),
            (true, [("b", "ırmak"), ("a", "Irmak")]),
        ] {
            for skip_total_count in [false, true] {
                let page = taxonomy::list_person_page_fast(
                    &pool,
                    libraries,
                    descending,
                    0,
                    2,
                    emby_db::repo::people::PersonListFields {
                        skip_total_count,
                        ..Default::default()
                    },
                )
                .await?;
                assert_eq!(page.total_count, if skip_total_count { 0 } else { 2 });
                assert_eq!(
                    page.items
                        .iter()
                        .map(|row| (row.identity_key.as_str(), row.name.as_str()))
                        .collect::<Vec<_>>(),
                    expected
                );
            }
            assert!(
                taxonomy::list_person_page_fast(
                    &pool,
                    libraries,
                    descending,
                    2,
                    1,
                    Default::default()
                )
                .await?
                .items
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
        let mut film = empty_media_insert("Film".into(), "Movie", library);
        film.people = json!([{"Id":"a","Name":"Irmak"},{"Id":"b","Name":"irmak"}]);
        items::insert(&pool, &film).await?;

        let libraries = &[library];
        assert_eq!(
            taxonomy::list_person_page_fast(&pool, libraries, false, 0, 0, Default::default())
                .await?
                .total_count,
            2
        );
        for (descending, expected) in [
            (false, [("a", "Irmak"), ("b", "irmak")]),
            (true, [("b", "irmak"), ("a", "Irmak")]),
        ] {
            for (start, (key, name)) in expected.into_iter().enumerate() {
                let rows = taxonomy::list_person_page_fast(
                    &pool,
                    libraries,
                    descending,
                    start as i64,
                    1,
                    Default::default(),
                )
                .await?
                .items;
                assert_eq!(rows[0].name, name);
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].identity_key, key);
            }
        }
        assert_eq!(
            taxonomy::list_person_page_fast(&pool, libraries, false, 0, 0, Default::default())
                .await?
                .total_count,
            2
        );
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn person_taxonomy_reads_visible_credits_and_paginates_stably() -> Result<()> {
    with_taxonomy_db(Locale::Default, check_person_visibility).await?;
    with_taxonomy_db(Locale::Default, check_count_batches).await
}

async fn check_person_visibility(pool: PgPool) -> Result<()> {
    let a = insert_test_library(&pool, "A", "movies").await;
    let b = insert_test_library(&pool, "B", "movies").await;
    let libraries = &[a, b];
    let mut one = empty_media_insert("First".into(), "Movie", a);
    one.people = json!([{"Id":"a1","Name":"Alice"},{"Id":"a2","Name":"bravo"},
        {"Id":"a1","Name":"Alice","Type":"Director"}]);
    let (_, first, _) = items::insert_with_status(&pool, &one).await?;
    let mut two = empty_media_insert("Second".into(), "Movie", b);
    two.people = json!([{"Id":"b1","Name":"alice"},{"Id":"b2","Name":"Charlie"}]);
    items::insert(&pool, &two).await?;
    let fast_person_count = async |libs: &[i64]| -> Result<i64> {
        Ok(
            taxonomy::list_person_page_fast(&pool, libs, false, 0, 0, Default::default())
                .await?
                .total_count,
        )
    };
    assert_eq!(fast_person_count(libraries).await?, 4);
    sqlx::query("DELETE FROM person_credits WHERE entity_id=$1 AND ordinal=2")
        .bind(first)
        .execute(&pool)
        .await?;
    assert_eq!(fast_person_count(libraries).await?, 4);
    assert_eq!(fast_person_count(&[a]).await?, 2);
    for (descending, keys, names) in [
        (
            false,
            ["a1", "b1", "a2", "b2"],
            ["Alice", "alice", "bravo", "Charlie"],
        ),
        (
            true,
            ["b2", "a2", "b1", "a1"],
            ["Charlie", "bravo", "alice", "Alice"],
        ),
    ] {
        let rows = taxonomy::list_person_page_fast(
            &pool,
            libraries,
            descending,
            0,
            10,
            Default::default(),
        )
        .await?
        .items;
        assert_eq!(
            rows.iter()
                .map(|r| r.identity_key.as_str())
                .collect::<Vec<_>>(),
            keys
        );
        assert_eq!(
            rows.iter().map(|r| r.name.as_str()).collect::<Vec<_>>(),
            names
        );
        assert_eq!(
            taxonomy::list_person_page_fast(&pool, libraries, descending, 1, 1, Default::default())
                .await?
                .items
                .into_iter()
                .map(|r| r.identity_key)
                .collect::<Vec<_>>(),
            [keys[1]]
        );
    }
    // A new credit is visible in the first statement after commit.
    sqlx::query(
        "WITH delta AS (INSERT INTO people (identity_key, name) VALUES ('new','Delta') RETURNING id)
         INSERT INTO person_credits (entity_id, ordinal, person_id, credited_name, person_type)
         SELECT $1, 2, id, 'Delta', 'Actor' FROM delta",
    )
    .bind(first)
    .execute(&pool)
    .await?;
    assert_eq!(fast_person_count(libraries).await?, 5);
    assert_eq!(fast_person_count(&[b]).await?, 2);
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
             RETURNING id, name
         )
         INSERT INTO person_credits (entity_id, ordinal, person_id, credited_name, person_type)
         SELECT $1, (row_number() OVER () + 2)::int, id, name, 'Actor' FROM actors",
    )
    .bind(entity)
    .execute(pool)
    .await?;
    sqlx::query("VACUUM (ANALYZE) people, person_credits")
        .execute(pool)
        .await?;
    let pages: Vec<String> = sqlx::query_scalar(
        "SELECT statement FROM pg_prepared_statements
          WHERE statement LIKE 'WITH %page AS MATERIALIZED%JOIN person_profiles person%'",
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
        assert!(
            plan.contains("person_credits") && plan.contains("media_entities"),
            "{plan}"
        );
        assert!(
            plan.contains("CTE page") && plan.contains("Limit"),
            "{plan}"
        );
        assert!(!plan.contains("media_versions"), "{plan}");
        assert!(
            plan.lines()
                .filter(|line| line.contains("person_provider_ids") && line.contains("loops="))
                .all(|line| line
                    .rsplit_once("loops=")
                    .unwrap()
                    .1
                    .trim_end_matches(')')
                    .parse::<usize>()
                    .unwrap()
                    <= 20),
            "{plan}"
        );
    }
    Ok(())
}

// Counts must reflect committed version changes, never an in-flight transaction.
async fn check_count_batches(pool: PgPool) -> Result<()> {
    use sqlx::{Connection, PgConnection};

    let library = insert_test_library(&pool, "Batch", "movies").await;
    let mut movie = empty_media_insert("First".into(), "Movie", library);
    movie.path = Some("/movies/first.mkv".into());
    items::insert(&pool, &movie).await?;
    let counts = async || {
        items::count_by_type_for_user_in_libraries_with_policy(
            &pool,
            Some(library),
            None,
            None,
            None,
            Default::default(),
        )
        .await
    };
    assert_eq!(counts().await?, [("Movie".into(), 1)]);
    // Neither a second version nor a primary change alters the movie count.
    sqlx::query(
        "WITH added AS (
        INSERT INTO media_presentations(entity_id,library_id)
        SELECT id,library_id FROM media_entities WHERE library_id=$1
        RETURNING entity_id,library_id,id
    ) INSERT INTO media_versions(entity_id,library_id,presentation_id,path,run_time_ticks)
        SELECT entity_id,library_id,id,'/movies/first-4k.mkv',42 FROM added",
    )
    .bind(library)
    .execute(&pool)
    .await?;
    assert_eq!(counts().await?, [("Movie".into(), 1)]);
    let mut writer = PgConnection::connect_with(&pool.connect_options()).await?;
    for commit in [false, true] {
        let mut edit = writer.begin().await?;
        sqlx::query("DELETE FROM media_versions WHERE library_id=$1")
            .bind(library)
            .execute(&mut *edit)
            .await?;
        let remaining: i64 = sqlx::query_scalar("SELECT count(*) FROM media_entities WHERE library_id=$1 AND primary_version_id IS NOT NULL")
            .bind(library).fetch_one(&mut *edit).await?;
        assert_eq!(remaining, 0);
        assert_eq!(counts().await?, [("Movie".into(), 1)]);
        if commit {
            edit.commit().await?;
            assert!(counts().await?.is_empty());
        } else {
            edit.rollback().await?;
            assert_eq!(counts().await?, [("Movie".into(), 1)]);
        }
    }
    Ok(())
}
