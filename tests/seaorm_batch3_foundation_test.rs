//! Batch 3 resource IDs, search key backfill, and projected catalog reads.

use crate::common::{empty_media_insert, insert_test_library, test_database_url};
use anyhow::Result;
use emby_core::state::MediaResourceKind;
use emby_db::repo::{
    collections, items, playlists, resource_ids, search_index, settings, taxonomy, users,
};
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn resource_ids_union_resolution_search_index_backfill_and_person_projection() -> Result<()> {
    // A forced backfill rewrites every library and the startup marker is database-wide.
    let admin = emby_db::pool::create_pool(&test_database_url(), 1).await?;
    let name = format!("linlang_b3_{}_test", Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&admin)
        .await?;
    let options = admin.connect_options().as_ref().clone().database(&name);
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_lazy_with(options);
    let result = tokio::spawn(check_foundation(pool.clone())).await;
    pool.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE {name} WITH (FORCE)"
    )))
    .execute(&admin)
    .await?;
    result?
}

fn counts(stats: search_index::SearchIndexBackfillStats) -> (u64, u64, u64) {
    (
        stats.entities_updated,
        stats.people_updated,
        stats.collections_updated,
    )
}

async fn run_backfill(
    pool: &PgPool,
    force_all: bool,
) -> emby_db::DbResult<search_index::SearchIndexBackfillStats> {
    let mut stats = search_index::SearchIndexBackfillStats::default();
    let status =
        search_index::backfill_search_indexes_cancellable(pool, force_all, &mut stats, || false)
            .await?;
    assert_eq!(status, search_index::BackfillStatus::Complete);
    Ok(stats)
}

async fn check_foundation(pool: PgPool) -> Result<()> {
    emby_db::pool::run_migrations(&pool).await?;
    let user = users::insert(&pool, "owner", "", &json!({}), &json!({})).await?;
    let library = insert_test_library(&pool, "catalog", "movies").await;
    let mut item = empty_media_insert("小猫".into(), "Movie", library);
    item.path = Some("/media/cat.mkv".into());
    item.sort_name = None;
    item.people =
        json!([{"Id": "actor-1", "Name": "小明", "Type": "Actor", "ProviderIds":{"Tmdb":"42"}}]);
    item.extra_data = json!({"SeriesName": "故事", "ParsedName": "Kitten"});
    let movie = items::insert(&pool, &item).await?;
    let playlist = playlists::insert(&pool, "watch", user, None).await?;
    let collection = collections::insert(&pool, "动物", Some(user), false).await?;
    let person: i64 = sqlx::query_scalar(
        "UPDATE people SET overview='biography', premiere_date='2000-01-02 08:00:00+08'
         WHERE identity_key='actor-1'
         RETURNING id",
    )
    .fetch_one(&pool)
    .await?;
    let genre: i64 = sqlx::query_scalar(
        "INSERT INTO taxonomy_items (item_type, name) VALUES ('Genre', 'Drama') RETURNING id",
    )
    .fetch_one(&pool)
    .await?;

    for (id, kind) in [
        (movie, MediaResourceKind::MediaVersion),
        (library, MediaResourceKind::Library),
        (playlist, MediaResourceKind::Playlist),
        (collection, MediaResourceKind::Collection),
        (person, MediaResourceKind::Person),
        (genre, MediaResourceKind::Genre),
    ] {
        assert_eq!(
            resource_ids::resolve_resource_kind(&pool, id).await?,
            Some(kind)
        );
    }
    assert_eq!(resource_ids::resolve_resource_kind(&pool, -1).await?, None);

    sqlx::query("UPDATE media_entities SET search_text = '', pinyin_sort_name = ''")
        .execute(&pool)
        .await?;
    sqlx::query("UPDATE people SET search_text = ''")
        .execute(&pool)
        .await?;
    sqlx::query("UPDATE collections SET search_text = '', pinyin_sort_name = ''")
        .execute(&pool)
        .await?;
    let first = run_backfill(&pool, false).await?;
    assert_eq!(counts(first), (1, 1, 1));
    let projection: String = sqlx::query_scalar(
        r#"SELECT split_part(replace(statement, '"', ''), ' FROM ', 1)
           FROM pg_prepared_statements
           WHERE statement LIKE 'SELECT %ParsedName%FROM "media_entities"%'
             AND statement NOT LIKE '%pg_prepared_statements%'"#,
    )
    .fetch_one(&pool)
    .await?;
    assert!(
        projection.contains("extra_data -> 'ParsedName'"),
        "{projection}"
    );
    assert_eq!(projection.matches("extra_data").count(), 1);
    assert_eq!(
        settings::get(&pool, "search_index_backfill_v1")
            .await?
            .as_deref(),
        Some("done")
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT search_text FROM people")
            .fetch_one(&pool)
            .await?,
        search_index::person_search_text("小明")
    );
    assert_eq!(
        sqlx::query_as::<_, (String, String)>(
            "SELECT search_text, pinyin_sort_name FROM collections"
        )
        .fetch_one(&pool)
        .await?,
        search_index::collection_search_and_sort_keys("动物")
    );
    let movie_keys = || {
        sqlx::query_as::<_, (String, String)>(
            "SELECT search_text, pinyin_sort_name FROM media_entities",
        )
        .fetch_one(&pool)
    };
    assert_eq!(
        movie_keys().await?,
        search_index::entity_search_and_sort_keys("小猫", None, None, &item.extra_data)
    );

    // An empty key would qualify for startup backfill if the marker were ignored.
    sqlx::query("UPDATE people SET search_text = ''")
        .execute(&pool)
        .await?;
    let second = run_backfill(&pool, false).await?;
    assert_eq!(counts(second), (0, 0, 0));
    // Non-string ParsedName must still match the JSONB source guard without
    // contributing text to the index. Parent labels also stay out of search.
    item.extra_data["ParsedName"] = json!(12345);
    sqlx::query("UPDATE media_entities SET name = '大狗', extra_data = $1")
        .bind(&item.extra_data)
        .execute(&pool)
        .await?;
    let forced = run_backfill(&pool, true).await?;
    assert_eq!(counts(forced), (1, 1, 0));
    assert_eq!(
        movie_keys().await?,
        search_index::entity_search_and_sort_keys("大狗", None, None, &item.extra_data)
    );

    let people =
        taxonomy::list_person_page_fast(&pool, &[library], false, 0, 10, Default::default())
            .await?
            .items;
    assert_eq!(people.len(), 1);
    assert_eq!(people[0].id, person);
    assert_eq!(people[0].identity_key, "actor-1");
    assert!(people[0].overview.is_none() && people[0].premiere_date.is_none());
    assert_eq!(people[0].provider_ids, json!({}));
    let profile = emby_db::repo::people::get_by_id_in_libraries(
        &pool,
        person,
        &[library],
        Default::default(),
    )
    .await?
    .unwrap();
    assert_eq!(profile.overview.as_deref(), Some("biography"));
    assert_eq!(profile.provider_ids, json!({"Tmdb":"42"}));
    assert_eq!(profile.premiere_date, Some("2000-01-02T00:00:00Z".parse()?));

    for lite in [false, true] {
        let fields = if lite {
            items::MediaItemFields::BASIC
        } else {
            Default::default()
        };
        let page = items::query_items(
            &pool,
            &items::ItemQuery {
                library_id: Some(library),
                name_contains: Some("大狗".into()),
                enable_chinese_search: true,
                limit: Some(1),
                fields,
                ..Default::default()
            },
        )
        .await?;
        assert_eq!(page.total_count, 1);
        assert_eq!(page.items.len(), 1);
        let rows = items::get_by_ids_projected(&pool, &[movie], fields).await?;
        assert_eq!(rows.len(), 1);
        for row in [&page.items[0], &rows[0]] {
            assert_eq!(row.id, movie);
            assert_eq!(row.name, "大狗");
            assert_eq!(
                row.people,
                if lite {
                    json!([])
                } else {
                    let mut cast = item.people.clone();
                    cast[0]["PublicId"] = json!(person.to_string());
                    cast[0]["SortOrder"] = json!(0);
                    cast
                }
            );
        }
    }

    check_keyset_boundary(&pool, library).await
}

async fn check_keyset_boundary(pool: &PgPool, library: i64) -> Result<()> {
    // The original row is current. The last stale row falls on a second
    // page in each table, with NULL and empty title fields in the same batch.
    sqlx::query(
        "WITH contents AS (
            INSERT INTO content_identities(type) SELECT 'Movie' FROM generate_series(1,500) RETURNING id
        ), entities AS (
            INSERT INTO media_entities (library_id, type, name, original_title, sort_name, search_text, content_id)
            SELECT $1, 'Movie', 'movie ' || id, CASE WHEN id % 2 = 0 THEN '' END,
                   'sort ' || id, 'stale', id FROM contents
        ), actors AS (
            INSERT INTO people (identity_key, name, search_text)
            SELECT 'key-' || i, 'person ' || i, 'stale' FROM generate_series(1, 500) AS g(i)
        )
        INSERT INTO collections (name, search_text)
        SELECT 'collection ' || i, 'stale' FROM generate_series(1, 500) AS g(i)",
    )
    .bind(library)
    .execute(pool)
    .await?;
    let updated = run_backfill(pool, true).await?;
    assert_eq!(counts(updated), (500, 500, 500));
    let current = run_backfill(pool, true).await?;
    assert_eq!(counts(current), (0, 0, 0));
    Ok(())
}
