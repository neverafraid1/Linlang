//! Canonical person writes, scoped reads, and the MVCC identity count.

use crate::common::{empty_media_insert, insert_test_library, test_database_url};
use anyhow::Result;
use emby_db::repo::{VisibilityPolicy, items, people, search_index, taxonomy, users};
use people::{
    ConditionalLocalImageUpdate, PeopleFavoriteFilter, PersonMetadataRefresh, PersonStub,
};
use serde_json::{Value, json};
use sqlx::{Connection, PgConnection, PgPool};
use uuid::Uuid;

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
async fn people_stubs_credits_live_projection_and_favorites() -> Result<()> {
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

    let mut item = empty_media_insert("Film".into(), "Movie", library);
    item.path = Some("/media/cast.mkv".into());
    item.people = json!([
        {"Id":"writer","Name":"Writer","Type":"Writer","PrimaryImageTag":"stale"},
        {"Id":"actor","Name":"Alias","Type":"Actor","Role":"Lead","PublicId":"old"}
    ]);
    let version = items::insert(&pool, &item).await?;
    let writer = people::get_by_identity(&pool, "writer").await?.unwrap();
    assert_eq!(writer.name, "Writer");
    let credits: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM person_credits c
         JOIN media_entities e ON e.id = c.entity_id
         WHERE e.library_id = $1 AND e.primary_version_id IS NOT NULL",
    )
    .bind(library)
    .fetch_one(&pool)
    .await?;
    assert_eq!(credits, 2);

    let favorite_rows = || {
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM user_person_data WHERE user_id=$1 AND person_id=$2",
        )
        .bind(user)
        .bind(id)
        .fetch_one(&pool)
    };
    assert!(!people::set_favorite(&pool, user, id, false).await?);
    assert_eq!(favorite_rows().await?, 0);
    // A legacy false row is still an unset favorite.
    sqlx::query(
        "INSERT INTO user_person_data (user_id, person_id, is_favorite) VALUES ($1,$2,FALSE)",
    )
    .bind(user)
    .bind(id)
    .execute(&pool)
    .await?;
    assert!(!people::set_favorite(&pool, user, id, false).await?);
    assert!(!people::is_favorite(&pool, user, id).await?);
    assert!(people::set_favorite(&pool, user, id, true).await?);
    assert!(!people::set_favorite(&pool, user, id, true).await?);
    assert!(people::is_favorite(&pool, user, id).await?);
    assert_eq!(
        people::favorite_ids(&pool, user, &[writer.id, id, id]).await?,
        [id].into()
    );
    assert!(people::set_favorite(&pool, user, id, false).await?);
    assert!(!people::set_favorite(&pool, user, id, false).await?);
    assert!(!people::is_favorite(&pool, user, id).await?);
    assert_eq!(favorite_rows().await?, 0);

    let mut blocker = PgConnection::connect_with(&pool.connect_options()).await?;
    let mut lock = blocker.begin().await?;
    sqlx::query("SELECT id FROM people WHERE id = $1 FOR UPDATE")
        .bind(writer.id)
        .execute(&mut *lock)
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

    let cast = items::get_by_id(&pool, version).await?.unwrap().people;
    assert_eq!(
        cast,
        json!([
            {"Id":"writer","Name":"Writer","Type":"Writer","PublicId":writer.id.to_string(),
             "SortOrder":0,"ProviderIds":{}},
            {"Id":"actor","Name":"Alias","Type":"Actor","Role":"Lead","PublicId":id.to_string(),
             "PrimaryImageTag":"tag","SortOrder":1,"ProviderIds":row.provider_ids,"ImageUrl":"original"}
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
    let fresh = people::get_by_id(&pool, id).await?.unwrap();
    assert!(
        !people::clear_missing_local_image(&pool, "actor", "upload", fresh.date_modified).await?
    );
    people::set_local_image_by_id(&pool, id, "fresh", "new").await?;
    assert!(
        !people::clear_missing_local_image(&pool, "actor", "fresh", fresh.date_modified).await?
    );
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

    let original = items::get_by_id(&pool, version).await?.unwrap();
    assert!(original.people[1].get("PrimaryImageTag").is_none());
    check_superseded_person_refresh(&pool, &stale[0], writer.id).await?;
    // A contradictory provider binding must leave both title and credits intact.
    let bad = items::MediaItemUpdate {
        name: Some("Changed".into()),
        people: Some(json!([{"Id":"actor","Name":"Alias","ProviderIds":{"Tmdb":"99"}}])),
        ..Default::default()
    };
    assert!(matches!(
        items::update_metadata(&pool, version, &bad).await,
        Err(emby_db::DbError::Conflict(_))
    ));
    let after = items::get_by_id(&pool, version).await?.unwrap();
    assert_eq!((after.name, after.people), (original.name, original.people));
    Ok(())
}

async fn check_superseded_person_refresh(
    pool: &PgPool,
    first: &people::PortraitSnapshot,
    id: i64,
) -> Result<()> {
    let claimed = people::get_by_id(pool, id).await?.unwrap();
    sqlx::query("UPDATE people SET metadata_refresh_attempted_at = NOW() - INTERVAL '2 hours' WHERE id = $1")
        .bind(id).execute(pool).await?;
    let retry =
        people::claim_metadata_refreshes(pool, std::slice::from_ref(&first.identity_key)).await?;
    assert_eq!(retry.len(), 1);
    let empty = json!([]);
    let late_ids = json!({"Other":"late"});
    let late = || PersonMetadataRefresh {
        name: "Stale",
        overview: None,
        provider_ids: &late_ids,
        external_urls: &empty,
        premiere_date: None,
        production_locations: &empty,
        image_url: Some("late"),
        image_path: None,
        primary_image_tag: None,
    };
    // The older lookup loses ownership immediately, even before the retry succeeds.
    people::complete_claimed_metadata_refresh(pool, first, late()).await?;
    let row = people::get_by_id(pool, id).await?.unwrap();
    assert_eq!(row.date_modified, claimed.date_modified);
    assert_eq!(row.name, claimed.name);
    assert_eq!(row.provider_ids, claimed.provider_ids);
    // A completed import also invalidates the outstanding remote response.
    people::import_profile(
        pool,
        &row,
        PersonMetadataRefresh {
            name: "Imported",
            overview: Some("current"),
            provider_ids: &json!({}),
            external_urls: &empty,
            premiere_date: None,
            production_locations: &empty,
            image_url: None,
            image_path: None,
            primary_image_tag: None,
        },
    )
    .await?;
    people::complete_claimed_metadata_refresh(pool, &retry[0], late()).await?;
    let row = people::get_by_id(pool, id).await?.unwrap();
    assert_eq!(row.name, "Imported");
    assert_eq!(row.overview.as_deref(), Some("current"));
    assert_eq!(row.provider_ids, claimed.provider_ids);
    assert_eq!(row.image_url, claimed.image_url);
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn credit_update_waits_for_version_reassignment() -> Result<()> {
    isolated(|pool| check_version_reassignment(pool, false)).await
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn credit_update_rechecks_cross_library_version_reassignment() -> Result<()> {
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

    // Hold the move on a second session until the writer blocks.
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

    let blocker = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *tx)
        .await?;
    let commit_move = async {
        crate::common::wait_for_blocked_query(&mut tx, blocker).await?;
        tx.commit().await?;
        anyhow::Ok(())
    };
    let update = items::MediaItemUpdate {
        people: Some(json!([{"Id":"new","Name":"Alias","Role":"Lead"}])),
        ..Default::default()
    };
    let (moved, written) =
        tokio::join!(commit_move, items::update_metadata(&pool, version, &update));
    moved?;
    written?;
    let person = people::get_by_identity(&pool, "new").await?.unwrap();
    let original: Value = sqlx::query_scalar("SELECT people FROM catalog_entries WHERE id = $1")
        .bind(old_entity)
        .fetch_one(&pool)
        .await?;
    assert_eq!(original[0]["Name"], "Old");
    let projected = items::get_by_id(&pool, version).await?.unwrap();
    assert_eq!(projected.entity_id, new_entity);
    assert_eq!(projected.people[0]["PublicId"], person.id.to_string());
    assert_eq!(projected.people[0]["Name"], "Alias");
    assert_eq!(projected.people[0]["Role"], "Lead");
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn people_page_live_count_and_lateral_name_lookup() -> Result<()> {
    isolated(check_reads).await
}

async fn check_count_plan(pool: &PgPool, libraries: &[i64]) -> Result<()> {
    // Replay the actual prepared count, including the library set.
    let explain: String = sqlx::query_scalar(
        "SELECT format('EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) EXECUTE %I(%s)', name,
            (SELECT string_agg(quote_literal($1::bigint[]), ',') FROM unnest(parameter_types)))
         FROM pg_prepared_statements WHERE statement LIKE '%COUNT(DISTINCT%'
           AND statement LIKE '%person_credits%' AND statement NOT LIKE '%pg_prepared_statements%'",
    )
    .bind(libraries)
    .fetch_one(pool)
    .await?;
    let plan: Value = sqlx::query_scalar(sqlx::AssertSqlSafe(explain))
        .fetch_one(pool)
        .await?;
    let sql = plan.to_string();
    assert!(
        sql.contains("person_credits") && sql.contains("media_entities"),
        "{plan:#}"
    );
    assert!(
        !sql.contains("media_versions") && !sql.contains("person_provider_ids"),
        "{plan:#}"
    );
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
    let (_, entity, _) = items::insert_with_status(&pool, &movie).await?;
    let mut blocked = empty_media_insert("Tagged".into(), "Movie", b);
    blocked.path = Some("/media/b.mkv".into());
    blocked.tags = json!(["Hidden"]);
    blocked.people = json!([
        {"Id":"beta","Name":"Beta","Type":"Actor"},
        {"Id":"alice-1","Name":"ALICE","Type":"Actor"},
        {"Id":"li","Name":"李小明","Type":"Actor"}
    ]);
    items::insert(&pool, &blocked).await?;
    // Uncredited people make indexed identity probes cheaper than a table scan.
    sqlx::query(
        "INSERT INTO people (identity_key, name)
         SELECT 'uncredited-' || i, 'Actor ' || i FROM generate_series(1, 4096) i",
    )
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
        None,
    )
    .await?;
    assert_eq!(total, 5);
    assert_eq!(keys(&page), ["alice-1", "alice-2", "beta"]);
    check_count_plan(&pool, libraries).await?;

    // Both identities with the same name count, including beyond the last page.
    for (start, limit, counted, expected) in [
        (0, 1, true, vec!["alice-1"]),
        (1, 1, true, vec!["alice-2"]),
        (2, 1, true, vec![]),
        (0, 0, true, vec![]),
        (0, 1, false, vec!["alice-1"]),
    ] {
        let (page, total) = people::people_page(
            &pool,
            libraries,
            unrestricted,
            None,
            Some("Alice"),
            false,
            false,
            false,
            false,
            start,
            limit,
            counted,
            None,
        )
        .await?;
        assert_eq!(keys(&page), expected);
        assert_eq!(total, if counted { 2 } else { 0 });
    }

    let mut adult = empty_media_insert("Restricted".into(), "Movie", b);
    adult.path = Some("/media/c.mkv".into());
    adult.official_rating = Some("R".into());
    adult.people = json!([{"Id":"rated","Name":"Rated","Type":"Actor"}]);
    let rated = items::insert(&pool, &adult).await?;
    sqlx::query("VACUUM (ANALYZE) people, person_credits, media_entities")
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
        None,
    )
    .await?;
    assert_eq!((rows.len(), total), (6, 6));
    check_count_plan(&pool, libraries).await?;

    let fast = taxonomy::list_person_page_fast(&pool, libraries, false, 0, 10, Default::default())
        .await?
        .items;
    assert_eq!(
        keys(&fast),
        ["alice-1", "alice-2", "beta", "rated", "zhang", "li"]
    );
    let policy = VisibilityPolicy {
        parental_rating_limit: Some(5),
        blocked_tags: Some(&[" HIDDEN ".into()]),
        tag_blocking_mode_inclusive: false,
        ..Default::default()
    };
    let filtered = taxonomy::TaxonomyScope {
        visible_library_ids: libraries,
        include_item_types: None,
        parent_id: None,
        recursive: true,
        policy,
        entity_scope: taxonomy::EntityScope::All,
    }
    .list_person_page(
        &pool,
        &["Movie"],
        taxonomy::PersonPageQuery {
            search: None,
            enable_chinese_search: false,
            descending: false,
            by_date: false,
            favorite: None,
            start: 0,
            limit: 10,
            fields: Default::default(),
            ids: Default::default(),
        },
    )
    .await?
    .items;
    assert_eq!(keys(&filtered), ["alice-2", "beta", "zhang"]);
    let inclusive = VisibilityPolicy {
        tag_blocking_mode_inclusive: true,
        ..policy
    };
    let all_libraries: Vec<i64> = sqlx::query_scalar("SELECT id FROM libraries ORDER BY id")
        .fetch_all(&pool)
        .await?;
    let (included, _) = people::people_page(
        &pool,
        &all_libraries,
        inclusive,
        None,
        None,
        false,
        false,
        false,
        false,
        0,
        100,
        false,
        None,
    )
    .await?;
    assert_eq!(keys(&included), ["alice-1", "beta", "li"]);
    assert!(
        people::get_by_id_in_libraries(&pool, fast[0].id, &[a], unrestricted)
            .await?
            .is_none()
    );
    assert_eq!(
        people::get_by_name_in_libraries(&pool, "ALIce", libraries, policy)
            .await?
            .unwrap()
            .id,
        filtered[0].id
    );
    assert!(
        people::get_by_identity_in_libraries(&pool, "li", libraries, policy)
            .await?
            .is_none()
    );
    let ids = rows.iter().map(|r| r.id).collect::<Vec<_>>();
    let mut visible_ids = people::filtered_people_page(
        &pool,
        libraries,
        policy,
        &emby_db::repo::items::ItemQuery {
            ids: Some(ids.clone()),
            ..Default::default()
        },
        None,
        false,
    )
    .await?
    .items;
    visible_ids.sort_by_key(|p| p.id);
    for id in &ids {
        assert_eq!(
            people::has_visible_credit(&pool, *id, libraries, policy).await?,
            visible_ids.iter().any(|person| person.id == *id),
        );
    }
    assert!(!people::has_visible_credit(&pool, fast[0].id, &[a], unrestricted).await?);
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

    // Only the first Alice is a favorite. The other Alice is in the visible movie.
    for person in fast
        .iter()
        .filter(|person| person.identity_key != "alice-2")
    {
        people::set_favorite(&pool, user, person.id, true).await?;
    }
    let favorite = PeopleFavoriteFilter {
        rule: None,
        person_ids: Default::default(),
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
        None,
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
        None,
    )
    .await?;
    assert_eq!(keys(&matches), ["alice-2"]);
    assert_eq!(total, 1);

    // Removing an in-use profile is illegal. Removing its last live copy
    // hides the profile immediately, with no extra writes to the profile.
    let error = sqlx::query("DELETE FROM people WHERE identity_key = 'rated'")
        .execute(&pool)
        .await
        .unwrap_err();
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("23001")
    );
    items::delete_many(&pool, &[rated]).await?;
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
        None,
    )
    .await?;
    assert_eq!((page.len(), total), (5, 5));
    assert!(people::get_by_identity(&pool, "rated").await?.is_some());
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn credit_writes_lock_library_before_concurrent_delete() -> Result<()> {
    let pool = crate::common::test_pool_with_size(3).await;
    for replace in [true, false] {
        let library = insert_test_library(&pool, "Credit lock", "movies").await;
        let mut movie = empty_media_insert("Film".into(), "Movie", library);
        movie.path = Some(format!("/media/{library}/credits.mkv"));
        movie.people =
            json!([{"Id": format!("cast:{library}"), "Name":"Actor", "PublicId":"stale"}]);
        let version = items::insert(&pool, &movie).await?;
        let update = items::MediaItemUpdate {
            people: Some(if replace {
                json!([{"Name":"New Actor"}])
            } else {
                json!([])
            }),
            ..Default::default()
        };
        crate::common::assert_metadata_serializes_with_delete(&pool, version, &[library], async {
            items::update_metadata(&pool, version, &update)
                .await
                .map(|_| ())
        })
        .await?;
        assert!(items::get_by_id(&pool, version).await?.is_none());
    }
    Ok(())
}
