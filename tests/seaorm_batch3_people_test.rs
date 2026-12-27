//! Canonical person writes, scoped reads, and the MVCC identity count.

use crate::common::{empty_media_insert, insert_test_library, test_database_url};
use anyhow::Result;
use emby_db::repo::{VisibilityPolicy, items, people, search_index, users};
use people::{
    ConditionalLocalImageUpdate, PeopleFavoriteFilter, PersonMetadataRefresh, PersonStub,
};
use serde_json::{Value, json};
use sqlx::{Connection, PgConnection, PgPool};
use std::time::Duration;
use uuid::Uuid;

// Dirty markers and the backfill completion setting apply to the whole database.
// Keep one session for the repository calls so we can inspect their actual plans.
async fn isolated<F>(check: impl FnOnce(PgPool) -> F) -> Result<()>
where
    F: Future<Output = Result<()>> + Send + 'static,
{
    let admin = emby_db::pool::create_pool(&test_database_url(), 1).await?;
    let name = format!("linlang_b3_people_{}_test", Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&admin)
        .await?;
    let options = admin.connect_options().as_ref().clone().database(&name);
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_lazy_with(options);
    let result = tokio::spawn(check(pool.clone())).await;
    pool.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE {name} WITH (FORCE)"
    )))
    .execute(&admin)
    .await?;
    result?
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn people_stubs_credit_materialization_projection_cache_and_favorites() -> Result<()> {
    isolated(check_writes).await
}

async fn check_writes(pool: PgPool) -> Result<()> {
    emby_db::pool::run_migrations(&pool).await?;
    let user = users::insert(&pool, "viewer", "", &json!({}), &json!({})).await?;
    let library = insert_test_library(&pool, "cast", "movies").await;
    let stub = PersonStub {
        identity_key: "actor".into(),
        name: "   ".into(),
        provider_ids: json!({"Tmdb":"42"}),
        image_url: None,
    };
    let populated = PersonStub {
        name: "  Alice  ".into(),
        provider_ids: json!({"Imdb":"nm42"}),
        image_url: Some("original".into()),
        ..stub.clone()
    };
    let rows = people::upsert_stubs(&pool, &[stub, populated.clone()]).await?;
    assert_eq!(rows.len(), 1);
    let id = rows[0].id;
    assert_eq!(rows[0].name, "Alice");
    assert_eq!(rows[0].provider_ids, json!({"Imdb":"nm42","Tmdb":"42"}));
    assert_eq!(rows[0].image_url.as_deref(), Some("original"));
    sqlx::query("UPDATE people SET overview = 'bio', search_text = '' WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await?;
    let rows = people::upsert_stubs(
        &pool,
        &[PersonStub {
            image_url: Some("replacement".into()),
            ..populated
        }],
    )
    .await?;
    assert_eq!(rows[0].id, id);
    assert_eq!(rows[0].overview.as_deref(), Some("bio"));
    assert_eq!(rows[0].image_url.as_deref(), Some("original"));
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT search_text FROM people WHERE id = $1")
            .bind(id)
            .fetch_one(&pool)
            .await?,
        search_index::person_search_text("Alice")
    );

    sqlx::query("SELECT refresh_person_library_set_counts()")
        .execute(&pool)
        .await?;
    let mut item = empty_media_insert("Film".into(), "Movie", library);
    item.path = Some("/media/cast.mkv".into());
    item.people = json!([
        {"Id":"writer","Name":"Writer","Type":"Writer","PrimaryImageTag":"stale"},
        {"Id":"actor","Name":"Alias","Type":"Actor","Role":"Lead","PublicId":"old"}
    ]);
    let version = items::insert(&pool, &item).await?;
    people::materialize_item_credits(&pool, version).await?;
    let writer = people::get_by_identity(&pool, "writer").await?.unwrap();
    assert_eq!(writer.name, "Writer");
    let credits: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM person_credits c
         JOIN person_library_credits l USING (library_id, identity_key)
         WHERE c.library_id = $1 AND l.credit_count = 1",
    )
    .bind(library)
    .fetch_one(&pool)
    .await?;
    assert_eq!(credits, 2);
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT EXISTS(SELECT FROM person_count_dirty)")
            .fetch_one(&pool)
            .await?
    );

    people::set_favorite(&pool, user, id, true).await?;
    assert!(people::is_favorite(&pool, user, id).await?);
    assert_eq!(
        people::favorite_ids(&pool, user, &[writer.id, id, id]).await?,
        [id].into()
    );
    people::set_favorite(&pool, user, id, false).await?;
    assert!(!people::is_favorite(&pool, user, id).await?);

    let mut blocker = PgConnection::connect_with(&pool.connect_options()).await?;
    let mut lock = blocker.begin().await?;
    sqlx::query("SELECT id FROM people WHERE id = $1 FOR UPDATE")
        .bind(writer.id)
        .execute(&mut *lock)
        .await?;
    sqlx::query("SET lock_timeout = '1s'")
        .execute(&pool)
        .await?;
    let keys = ["writer".into(), "actor".into()];
    let claimed = people::claim_metadata_refreshes(&pool, &keys).await?;
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].identity_key, "actor");
    assert!(
        people::claim_metadata_refreshes(&pool, &keys)
            .await?
            .is_empty()
    );
    lock.rollback().await?;
    sqlx::query(
        "UPDATE people SET metadata_refreshed_at = NOW() - INTERVAL '31 days' WHERE id = $1",
    )
    .bind(writer.id)
    .execute(&pool)
    .await?;
    let stale = people::claim_metadata_refreshes(&pool, &keys).await?;
    assert_eq!(stale.len(), 1);
    assert_eq!(stale[0].identity_key, "writer");
    assert!(
        people::claim_metadata_refreshes(&pool, &keys)
            .await?
            .is_empty()
    );

    assert_eq!(
        people::set_local_image_by_id(&pool, id, "upload", "tag").await?,
        None
    );
    people::complete_claimed_metadata_refresh(
        &pool,
        &claimed[0],
        PersonMetadataRefresh {
            name: " Alice Updated ",
            overview: Some("updated"),
            provider_ids: &json!({"Other":"1"}),
            external_urls: &json!([]),
            premiere_date: Some("2000-01-01T00:00:00Z".parse()?),
            production_locations: &json!(["Paris"]),
            image_url: Some("remote"),
            image_path: Some("download"),
            primary_image_tag: Some("download-tag"),
        },
    )
    .await?;
    let row = people::get_by_id(&pool, id).await?.unwrap();
    assert_eq!(row.name, "Alice Updated");
    assert_eq!(row.overview.as_deref(), Some("updated"));
    assert_eq!(
        row.provider_ids,
        json!({"Imdb":"nm42","Tmdb":"42","Other":"1"})
    );
    assert_eq!(row.production_locations, json!(["Paris"]));
    assert_eq!(row.image_url.as_deref(), Some("original"));
    assert_eq!(row.image_path.as_deref(), Some("upload"));
    assert_eq!(row.primary_image_tag.as_deref(), Some("tag"));
    assert_eq!(
        people::set_local_image_if_unchanged(
            &pool,
            "actor",
            None,
            Some("original"),
            None,
            "download",
            "stale"
        )
        .await?,
        ConditionalLocalImageUpdate::Stale
    );

    people::cache_item_person_projection(&pool, version).await?;
    let cast: Value = sqlx::query_scalar("SELECT people FROM media_entities WHERE library_id = $1")
        .bind(library)
        .fetch_one(&pool)
        .await?;
    assert_eq!(
        cast,
        json!([
            {"Id":"writer","Name":"Writer","Type":"Writer","PublicId":writer.id.to_string()},
            {"Id":"actor","Name":"Alias","Type":"Actor","Role":"Lead","PublicId":id.to_string(),"PrimaryImageTag":"tag"}
        ])
    );
    assert_eq!(
        people::set_local_image_if_unchanged(
            &pool,
            "actor",
            Some("upload"),
            Some("original"),
            Some("tag"),
            "fresh",
            "new"
        )
        .await?,
        ConditionalLocalImageUpdate::Updated(Some("upload".into()))
    );
    people::clear_missing_local_image(&pool, "actor", "upload").await?;
    assert_eq!(
        people::clear_local_image_by_id(&pool, id).await?.as_deref(),
        Some("fresh")
    );
    assert!(
        people::get_by_id(&pool, id)
            .await?
            .unwrap()
            .image_url
            .is_none()
    );

    sqlx::query("UPDATE media_entities SET people = '[{\"Id\":\"legacy\",\"Name\":\"Legacy\"}]'")
        .execute(&pool)
        .await?;
    assert_eq!(people::backfill_people_from_entity_credits(&pool).await?, 1);
    assert_eq!(people::backfill_people_from_entity_credits(&pool).await?, 0);
    let legacy = people::get_by_identity(&pool, "legacy").await?.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT people->0->>'PublicId' FROM media_entities")
            .fetch_one(&pool)
            .await?,
        legacy.id.to_string()
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn materialization_waits_for_version_reassignment() -> Result<()> {
    isolated(|pool| check_version_reassignment(pool, false)).await
}

#[tokio::test]
#[ignore = "requires PostgreSQL 18"]
async fn materialization_retries_after_cross_library_version_reassignment() -> Result<()> {
    isolated(|pool| check_version_reassignment(pool, true)).await
}

async fn check_version_reassignment(pool: PgPool, cross_library: bool) -> Result<()> {
    emby_db::pool::run_migrations(&pool).await?;
    let library = insert_test_library(&pool, "move", "movies").await;
    let mut source = empty_media_insert("Source".into(), "Movie", library);
    source.path = Some("/media/source.mkv".into());
    source.people = json!([{"Id":"old","Name":"Old"}]);
    let (version, old_entity, _) = items::insert_with_status(&pool, &source).await?;
    let destination = if cross_library {
        insert_test_library(&pool, "destination", "movies").await
    } else {
        library
    };
    let mut target = empty_media_insert("Target".into(), "Movie", destination);
    target.path = Some("/media/target.mkv".into());
    target.people = json!([{"Id":"new","Name":"New"}]);
    let (_, new_entity, _) = items::insert_with_status(&pool, &target).await?;
    assert_ne!(old_entity, new_entity);

    // The single-connection pool is the materializer. Keep the presentation
    // move uncommitted on a second session until PostgreSQL reports the wait.
    let writer_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&pool)
        .await?;
    let mut mover = PgConnection::connect_with(&pool.connect_options()).await?;
    let mut tx = mover.begin().await?;
    let presentation: i64 =
        sqlx::query_scalar("SELECT presentation_id FROM media_versions WHERE id = $1 FOR UPDATE")
            .bind(version)
            .fetch_one(&mut *tx)
            .await?;
    sqlx::query("UPDATE media_presentations SET entity_id = $1, library_id = $2 WHERE id = $3")
        .bind(new_entity)
        .bind(destination)
        .bind(presentation)
        .execute(&mut *tx)
        .await?;
    sqlx::query("UPDATE media_versions SET entity_id = $1, library_id = $2 WHERE id = $3")
        .bind(new_entity)
        .bind(destination)
        .bind(version)
        .execute(&mut *tx)
        .await?;

    let commit_move = async {
        while !sqlx::query_scalar::<_, bool>("SELECT pg_backend_pid() = ANY(pg_blocking_pids($1))")
            .bind(writer_pid)
            .fetch_one(&mut *tx)
            .await?
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tx.commit().await
    };
    let (moved, materialized) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            commit_move,
            people::materialize_item_credits(&pool, version)
        )
    })
    .await?;
    moved?;
    materialized?;

    assert!(people::get_by_identity(&pool, "old").await?.is_none());
    let person = people::get_by_identity(&pool, "new").await?.unwrap();
    let original: Value = sqlx::query_scalar("SELECT people FROM media_entities WHERE id = $1")
        .bind(old_entity)
        .fetch_one(&pool)
        .await?;
    assert_eq!(original, source.people);
    let projected: Value = sqlx::query_scalar("SELECT people FROM media_entities WHERE id = $1")
        .bind(new_entity)
        .fetch_one(&pool)
        .await?;
    assert_eq!(projected[0]["PublicId"], person.id.to_string());
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn people_page_rollup_short_circuit_dirty_fallback_and_lateral_name_lookup() -> Result<()> {
    isolated(check_reads).await
}

async fn check_count_plan(pool: &PgPool, libraries: &[i64], dirty: bool) -> Result<()> {
    // Replay the actual prepared count, binding the same library set in both branches.
    let explain: String = sqlx::query_scalar(
        "SELECT format('EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) EXECUTE %I(%s)', name,
            (SELECT string_agg(quote_literal($1::bigint[]), ',') FROM unnest(parameter_types)))
         FROM pg_prepared_statements WHERE statement LIKE '%person_library_set_counts%'
           AND statement LIKE '%person_library_credits%' AND statement NOT LIKE '%pg_prepared_statements%'",
    ).bind(libraries).fetch_one(pool).await?;
    let plan: Value = sqlx::query_scalar(sqlx::AssertSqlSafe(explain))
        .fetch_one(pool)
        .await?;
    let mut nodes = vec![&plan[0]["Plan"]];
    let mut scans = std::collections::HashMap::new();
    let mut covered = false;
    while let Some(node) = nodes.pop() {
        if let Some(relation) = node["Relation Name"].as_str() {
            scans.insert(relation, node["Actual Loops"].as_u64().unwrap() > 0);
        }
        if node["Index Name"] == "people_identity_name_cover_idx"
            && node["Actual Loops"].as_u64().is_some_and(|loops| loops > 0)
        {
            assert_eq!(node["Node Type"], "Index Only Scan", "{plan:#}");
            assert_eq!(node["Heap Fetches"], 0, "{plan:#}");
            covered = true;
        }
        if let Some(children) = node["Plans"].as_array() {
            nodes.extend(children);
        }
    }
    assert_eq!(
        scans.get("person_library_set_counts"),
        Some(&!dirty),
        "{plan:#}"
    );
    assert_eq!(
        scans.get("person_library_credits"),
        Some(&dirty),
        "{plan:#}"
    );
    assert_eq!(covered, dirty, "{plan:#}");
    Ok(())
}

fn keys(rows: &[people::PersonRow]) -> Vec<&str> {
    rows.iter().map(|p| p.identity_key.as_str()).collect()
}

async fn check_reads(pool: PgPool) -> Result<()> {
    emby_db::pool::run_migrations(&pool).await?;
    let user = users::insert(&pool, "viewer", "", &json!({}), &json!({})).await?;
    let a = insert_test_library(&pool, "movies-a", "movies").await;
    let b = insert_test_library(&pool, "movies-b", "movies").await;
    let libraries = &[a, b];
    let mut movie = empty_media_insert("Visible".into(), "Movie", a);
    movie.path = Some("/media/a.mkv".into());
    movie.people = json!([
        {"Id":"zhang","Name":"张小明","Type":"Actor"},
        {"Id":"beta","Name":"Beta","Type":"Actor"},
        {"Id":"alice-2","Name":"Alice","Type":"Actor"}
    ]);
    let (visible, entity, _) = items::insert_with_status(&pool, &movie).await?;
    people::materialize_item_credits(&pool, visible).await?;
    let mut blocked = empty_media_insert("Tagged".into(), "Movie", b);
    blocked.path = Some("/media/b.mkv".into());
    blocked.tags = json!(["Hidden"]);
    blocked.people = json!([
        {"Id":"beta","Name":"Beta","Type":"Actor"},
        {"Id":"alice-1","Name":"ALICE","Type":"Actor"},
        {"Id":"li","Name":"李小明","Type":"Actor"}
    ]);
    let tagged = items::insert(&pool, &blocked).await?;
    people::materialize_item_credits(&pool, tagged).await?;
    // Uncredited people make indexed identity probes cheaper than a table scan.
    sqlx::query(
        "INSERT INTO people (identity_key, name)
         SELECT 'uncredited-' || i, 'Actor ' || i FROM generate_series(1, 4096) i",
    )
    .execute(&pool)
    .await?;
    sqlx::query("SELECT refresh_person_library_set_counts()")
        .execute(&pool)
        .await?;
    sqlx::query("SET plan_cache_mode = force_generic_plan")
        .execute(&pool)
        .await?;
    let unrestricted = VisibilityPolicy::default();
    let (page, total) = people::people_page(
        &pool,
        libraries,
        unrestricted,
        None,
        None,
        true,
        false,
        false,
        true,
        0,
        3,
        true,
    )
    .await?;
    assert_eq!(total, 5);
    assert_eq!(keys(&page), ["alice-1", "alice-2", "beta"]);
    check_count_plan(&pool, libraries, false).await?;

    let mut adult = empty_media_insert("Restricted".into(), "Movie", b);
    adult.path = Some("/media/c.mkv".into());
    adult.official_rating = Some("R".into());
    adult.people = json!([{"Id":"rated","Name":"Rated","Type":"Actor"}]);
    let rated = items::insert(&pool, &adult).await?;
    people::materialize_item_credits(&pool, rated).await?;
    sqlx::query("VACUUM (ANALYZE) people, person_library_credits")
        .execute(&pool)
        .await?;
    let (rows, total) = people::people_page(
        &pool,
        libraries,
        unrestricted,
        None,
        None,
        true,
        false,
        true,
        true,
        0,
        10,
        true,
    )
    .await?;
    assert_eq!((rows.len(), total), (6, 6));
    check_count_plan(&pool, libraries, true).await?;

    let names = [
        "Beta",
        "missing",
        "aLiCe",
        "BETA",
        "李小明",
        "Rated",
        "张小明",
        "alice",
    ]
    .map(String::from);
    let fast = people::get_by_names_in_libraries(&pool, &names, libraries, unrestricted).await?;
    assert_eq!(keys(&fast), ["beta", "alice-1", "li", "rated", "zhang"]);
    let policy = VisibilityPolicy {
        parental_rating_limit: Some(5),
        blocked_tags: Some(&[" HIDDEN ".into()]),
        tag_blocking_mode_inclusive: false,
    };
    let filtered = people::get_by_names_in_libraries(&pool, &names, libraries, policy).await?;
    assert_eq!(keys(&filtered), ["beta", "alice-2", "zhang"]);
    let inclusive = VisibilityPolicy {
        tag_blocking_mode_inclusive: true,
        ..policy
    };
    let included = people::list_in_libraries(&pool, None, inclusive).await?;
    assert_eq!(keys(&included), ["alice-1", "beta", "li"]);
    assert!(
        people::get_by_id_in_libraries(&pool, fast[1].id, &[a], unrestricted)
            .await?
            .is_none()
    );
    assert_eq!(
        people::get_by_name_in_libraries(&pool, "ALIce", libraries, policy)
            .await?
            .unwrap()
            .id,
        filtered[1].id
    );
    assert!(
        people::get_by_identity_in_libraries(&pool, "li", libraries, policy)
            .await?
            .is_none()
    );
    let ids = rows.iter().map(|r| r.id).collect::<Vec<_>>();
    let visible_ids = people::get_by_ids_in_libraries(&pool, &ids, libraries, policy).await?;
    let mut expected = filtered.iter().map(|p| p.id).collect::<Vec<_>>();
    expected.sort_unstable();
    assert_eq!(
        visible_ids.iter().map(|p| p.id).collect::<Vec<_>>(),
        expected
    );
    let identities = people::identity_keys_by_ids(&pool, &ids).await?;
    assert_eq!(identities.len(), 6);
    for row in &rows {
        assert_eq!(identities[&row.id], row.identity_key);
    }

    for person in &fast {
        people::set_favorite(&pool, user, person.id, true).await?;
    }
    let favorite = PeopleFavoriteFilter {
        user_id: user,
        is_favorite: true,
        entity_ids: Some(&[entity]),
        include_item_types: Some(&["MoViE".into()]),
        parent_id: None,
        recursive: true,
    };
    let (matches, total) = people::people_page(
        &pool,
        libraries,
        unrestricted,
        Some(&favorite),
        Some(" 小明 "),
        true,
        false,
        false,
        false,
        0,
        10,
        true,
    )
    .await?;
    assert_eq!(keys(&matches), ["zhang"]);
    assert_eq!(total, 1);
    let nonfavorite = PeopleFavoriteFilter {
        is_favorite: false,
        ..favorite
    };
    let (matches, total) = people::people_page(
        &pool,
        libraries,
        unrestricted,
        Some(&nonfavorite),
        None,
        false,
        true,
        true,
        false,
        0,
        10,
        true,
    )
    .await?;
    assert_eq!(keys(&matches), ["alice-2"]);
    assert_eq!(total, 1);

    // Identity buckets include canonical rows with blank display names, but
    // a credit whose person has not been materialized is not yet a person.
    sqlx::query("UPDATE people SET name = ' ' WHERE identity_key = 'beta'")
        .execute(&pool)
        .await?;
    sqlx::query("DELETE FROM people WHERE identity_key = 'rated'")
        .execute(&pool)
        .await?;
    for refresh in [false, true] {
        if refresh {
            sqlx::query("SELECT refresh_person_library_set_counts()")
                .execute(&pool)
                .await?;
        }
        let (page, total) = people::people_page(
            &pool,
            libraries,
            unrestricted,
            None,
            None,
            false,
            false,
            false,
            false,
            0,
            10,
            true,
        )
        .await?;
        assert_eq!((page.len(), total), (5, 5));
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL 18"]
async fn credit_writes_lock_library_before_concurrent_delete() -> Result<()> {
    let pool = crate::common::test_pool_with_size(3).await;
    for materialize in [true, false] {
        let library = insert_test_library(&pool, "Credit lock", "movies").await;
        let mut movie = empty_media_insert("Film".into(), "Movie", library);
        movie.path = Some(format!("/media/{library}/credits.mkv"));
        movie.people =
            json!([{"Id": format!("cast:{library}"), "Name":"Actor", "PublicId":"stale"}]);
        let version = items::insert(&pool, &movie).await?;
        crate::common::assert_metadata_serializes_with_delete(&pool, version, &[library], async {
            if materialize {
                people::materialize_item_credits(&pool, version).await
            } else {
                people::cache_item_person_projection(&pool, version).await
            }
        })
        .await?;
        people::materialize_item_credits(&pool, version).await?;
        people::cache_item_person_projection(&pool, version).await?;
    }
    Ok(())
}
