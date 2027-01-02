//! SeaORM Batch 2 Task 6 (`collections`, `smart_collections`, `external_lists`) PostgreSQL 19 integration regressions.

use crate::common::{empty_media_insert, insert_test_library, test_pool, unique_tmdb_id};
use emby_db::repo::collections::CollectionEdit;
use emby_db::repo::{
    VisibilityPolicy, collections, external_lists as lists, images, items, libraries,
    smart_collections, users,
};
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;

async fn add_cover(pool: &PgPool, id: i64) -> String {
    let path = format!("/tmp/curation-{id}.jpg");
    images::upsert_owner_image(
        pool,
        "Collection",
        id,
        "Primary",
        Some(0),
        &path,
        "cover",
        None,
        None,
        42,
        "jpg",
    )
    .await
    .unwrap();
    path
}

fn entry(position: i32, tmdb: &str) -> lists::UpsertExternalListItem {
    lists::UpsertExternalListItem {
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
    }
}

async fn movie(pool: &PgPool, library: i64, tmdb: &str, tags: serde_json::Value) -> i64 {
    let mut input = empty_media_insert(format!("movie-{tmdb}"), "Movie", library);
    input.path = Some(format!("/media/{tmdb}.mkv"));
    input.provider_ids = json!({"Tmdb": tmdb});
    input.tags = tags;
    items::insert(pool, &input).await.unwrap()
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn collections_smart_adoption_and_external_list_item_id_preservation() {
    let pool = test_pool().await;
    let name = format!("curation-{}", Uuid::new_v4());
    let user = users::insert(&pool, &name, "", &json!({}), &json!({}))
        .await
        .unwrap();
    let library = insert_test_library(&pool, &name, "movies").await;
    let indexed = unique_tmdb_id().to_string();
    let fallback = unique_tmdb_id().to_string();
    let v2 = movie(&pool, library, &indexed, json!([])).await;
    let v3 = movie(&pool, library, &fallback, json!(["Hidden"])).await;
    let id = collections::insert_with_items(&pool, &name, None, &[v2, v3], false)
        .await
        .unwrap();
    let initial_revision = async |id| {
        let row = collections::get_by_id(&pool, id).await.unwrap().unwrap();
        assert_eq!(row.created_at, row.date_modified);
    };
    initial_revision(id).await;
    let cover = add_cover(&pool, id).await;
    assert!(
        collections::set_favorite(&pool, user, id, true)
            .await
            .unwrap()
    );
    assert!(
        !collections::set_favorite(&pool, user, id, true)
            .await
            .unwrap()
    );
    assert!(
        collections::favorite_ids(&pool, user, &[id])
            .await
            .unwrap()
            .contains(&id)
    );

    let tmdb = unique_tmdb_id().to_string();
    let (other, created) = collections::upsert_tmdb_collection(&pool, &tmdb, "A", None, &[v2])
        .await
        .unwrap();
    assert!(created);
    initial_revision(other).await;
    assert_eq!(
        collections::upsert_tmdb_collection(&pool, &tmdb, "A", None, &[v3])
            .await
            .unwrap(),
        (other, false)
    );
    assert_eq!(
        items::query_ordered_version_ids(
            &pool,
            &items::ItemQuery {
                collection_id: Some(other),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
        [v2, v3]
    );
    let appended = collections::get_by_id(&pool, other).await.unwrap().unwrap();
    assert!(appended.date_modified > appended.created_at);
    crate::common::set_artwork(&pool, v2, &[("Primary", "v2-poster")]).await;
    crate::common::set_artwork(&pool, v3, &[("Primary", "v3-poster")]).await;
    let scope = collections::PublicCollectionSampleScope {
        allowed_library_ids: Some(&[library]),
        blocked_tags: &["hidden".into()],
        ..Default::default()
    };
    assert_eq!(
        collections::sample_boxset_versions(&pool, &scope, 1, 10, &[])
            .await
            .unwrap(),
        [(other, vec![v2])]
    );
    // Only id has user data. The other collection must still pass the negative filter.
    for (sort, favorite, expected, total) in [
        ("SortName", None, other, 2),
        ("DateCreated", None, id, 2),
        ("SortName", Some(true), id, 1),
        ("SortName", Some(false), other, 1),
    ] {
        let query = collections::CollectionBrowseQuery {
            viewer_user_id: user,
            is_admin: false,
            visible_library_ids: &[library],
            policy: VisibilityPolicy::default(),
            collection_ids: &[id, other],
            requested_item_ids: &[v2],
            exclude_tokens: &[],
            include_user_data: favorite.is_none(),
            is_favorite: favorite,
            search_term: None,
            enable_chinese_search: false,
            enable_pinyin_sort: false,
            name_starts_with: None,
            name_starts_with_or_greater: None,
            name_less_than: None,
            sort_by: Some(sort),
            sort_order: Some("Ascending"),
            start_index: 0,
            limit: Some(1),
        };
        let page = collections::browse_page_in_scope(&pool, &query, Some(&[library]), None, true)
            .await
            .unwrap();
        assert_eq!(page.total_count, total);
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].collection.id, expected);
        assert_eq!(page.items[0].is_favorite, expected == id);
        assert_eq!(page.items[0].visible_child_count, Some(2));
        let cards = collections::browse_page_in_scope(&pool, &query, Some(&[library]), None, false)
            .await
            .unwrap();
        assert_eq!(cards.total_count, total);
        assert_eq!(cards.items[0].collection.id, expected);
        assert_eq!(cards.items[0].visible_child_count, None);
        if favorite == Some(false) {
            let set_favorite = async |value| {
                collections::set_favorite(&pool, user, other, value)
                    .await
                    .unwrap()
            };
            let has_row = async || {
                sqlx::query_scalar::<_, bool>("SELECT EXISTS (SELECT FROM user_collection_data WHERE user_id = $1 AND collection_id = $2)")
                    .bind(user).bind(other).fetch_one(&pool).await.unwrap()
            };
            assert!(!set_favorite(false).await);
            assert!(!has_row().await);
            assert!(set_favorite(true).await);
            assert!(set_favorite(false).await);
            assert!(!has_row().await);
            // Legacy explicit false rows must still match the same filter.
            sqlx::query("INSERT INTO user_collection_data (user_id, collection_id, is_favorite) VALUES ($1,$2,false)")
                .bind(user).bind(other).execute(&pool).await.unwrap();
            let explicit = collections::browse_page(&pool, &query).await.unwrap();
            assert_eq!(explicit.total_count, 1);
            assert_eq!(explicit.items[0].collection.id, other);
            assert!(!explicit.items[0].is_favorite);
        }
    }
    let matched = smart_collections::publish(
        &pool,
        smart_collections::CollectionDestination::Adopt(id),
        smart_collections::CollectionRule {
            name: &name,
            overview: Some("smart"),
            update_overview: true,
            collection_type: "movies",
            config: &json!({}),
            ordered_version_ids: &[v3, v2, v3],
        },
    )
    .await
    .unwrap();
    assert_eq!(matched, 2);
    assert_eq!(
        items::query_ordered_version_ids(
            &pool,
            &items::ItemQuery {
                collection_id: Some(id),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
        [v3, v2]
    );
    assert_eq!(
        collections::delete_if_unmanaged(&pool, id).await.unwrap(),
        collections::DeleteCollectionOutcome::Managed
    );
    let rule = smart_collections::get_by_collection_id(&pool, id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rule.overview.as_deref(), Some("smart"));
    assert_eq!(rule.matched_count, matched);
    assert!(rule.last_synced_at.is_some());
    check_smart_membership_refresh(&pool, &rule, v3, v2)
        .await
        .unwrap();

    let input = lists::NewExternalList {
        name: &name,
        provider: "tmdb_list",
        source_url: "",
        source_list_id: "1",
        output_mode: "collection",
        target_library_id: None,
        target_collection_id: None,
        show_missing_items: false,
        collection_type: "movies",
        source_library_ids: Some(&[library]),
        pinned_item_ids: &[v2],
        max_items: None,
        auto_refresh_hours: 24,
        enabled: true,
    };
    check_library_ownership(&pool, &input).await.unwrap();
    check_list_recovery(&pool, &input).await.unwrap();
    let (list, target) = lists::insert_with_collection(&pool, &input, None, None, false)
        .await
        .unwrap();
    assert_eq!(list.target_collection_id, Some(target));
    assert!(
        lists::due_ids(&pool, chrono::Utc::now())
            .await
            .unwrap()
            .contains(&list.id)
    );
    let target_cover = add_cover(&pool, target).await;
    let target_tmdb = unique_tmdb_id().to_string();
    // External-managed collections must reject generic manual metadata edits.
    assert!(matches!(
        collections::update_manual_metadata(
            &pool,
            target,
            None,
            None,
            false,
            Some(&json!({"Tmdb":target_tmdb})),
            None,
        )
        .await,
        Err(emby_db::DbError::Conflict(_))
    ));
    // Verify manual collection metadata update + unchanged-write xmin idempotence.
    let manual_collection =
        collections::insert_with_items(&pool, &format!("{name}-manual"), None, &[v2], false)
            .await
            .unwrap();
    let manual_tmdb = unique_tmdb_id().to_string();
    assert!(
        collections::update_manual_metadata(
            &pool,
            manual_collection,
            None,
            None,
            false,
            Some(&json!({"Tmdb":manual_tmdb})),
            None,
        )
        .await
        .unwrap()
    );
    let version = || {
        sqlx::query_scalar::<_, String>("SELECT xmin::text FROM collections WHERE id = $1")
            .bind(manual_collection)
            .fetch_one(&pool)
    };
    let before = version().await.unwrap();
    for provider_ids in [None, Some(json!({"Tmdb":manual_tmdb}))] {
        assert!(
            !collections::update_manual_metadata(
                &pool,
                manual_collection,
                None,
                None,
                false,
                provider_ids.as_ref(),
                None,
            )
            .await
            .unwrap()
        );
        assert_eq!(version().await.unwrap(), before);
    }
    collections::delete(&pool, manual_collection).await.unwrap();
    assert!(
        collections::identify_unlocked(&pool, target, &json!({"Tmdb":target_tmdb}))
            .await
            .unwrap()
    );
    assert_eq!(
        collections::upsert_tmdb_collection(&pool, &target_tmdb, "Ignored", None, &[v2])
            .await
            .unwrap(),
        (target, false)
    );
    assert!(
        items::query_ordered_version_ids(
            &pool,
            &items::ItemQuery {
                collection_id: Some(target),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .is_empty()
    );
    let localized = |position, tmdb: &str| lists::UpsertExternalListItem {
        overview: Some(format!("简介-{tmdb}")),
        poster_url: Some(format!("/{tmdb}.jpg")),
        genres: json!(["剧情"]),
        ..entry(position, tmdb)
    };
    let initial = [localized(1, "1"), localized(2, &indexed)];
    use lists::SyncChange;
    let (list, _) = lists::publish_sync(
        &pool,
        &list,
        SyncChange::Fetched {
            misses: &[],
            items: &initial,
            matched: 0,
            versions: Some(&[]),
            at: chrono::Utc::now(),
        },
    )
    .await
    .unwrap();
    let before = lists::list_items(&pool, list.id).await.unwrap();
    assert_eq!(before.len(), 2);
    let (id1, id2) = (before[0].id, before[1].id);
    assert!(id2 > id1);
    let next = [entry(1, &indexed), entry(2, &fallback)];
    let (list, _) = lists::publish_sync(
        &pool,
        &list,
        SyncChange::Fetched {
            misses: &[],
            items: &next,
            matched: 0,
            versions: Some(&[]),
            at: chrono::Utc::now(),
        },
    )
    .await
    .unwrap();
    let after = lists::list_items(&pool, list.id).await.unwrap();
    assert_eq!(after.len(), 2);
    assert_eq!(after[0].id, id2);
    assert_eq!(after[0].overview, initial[1].overview);
    assert_eq!(after[0].poster_url, initial[1].poster_url);
    assert_eq!(after[0].genres, initial[1].genres);
    assert!(after[1].id > id2);
    assert!(lists::get_item_by_id(&pool, id1).await.unwrap().is_none());

    // Both titles must match through the normalized bindings.
    let bound: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM media_entity_provider_ids
        WHERE library_id=$1 AND provider='tmdb' AND external_id=ANY($2)",
    )
    .bind(library)
    .bind(vec![indexed.clone(), fallback.clone()])
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(bound, 2);
    let stubs = lists::list_item_stubs(&pool, list.id).await.unwrap();
    let matches =
        lists::match_items_to_local_targets(&pool, &stubs, &[library], VisibilityPolicy::default())
            .await
            .unwrap();
    assert_eq!(matches[&id2].version_id, v2);
    assert_eq!(matches[&after[1].id].version_id, v3);
    let policy = VisibilityPolicy {
        blocked_tags: Some(&[" hidden ".into()]),
        ..Default::default()
    };
    let visible = lists::match_items_to_local_targets(&pool, &stubs, &[library], policy)
        .await
        .unwrap();
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[&id2], matches[&id2]);
    let pins =
        lists::filter_visible_pinned_targets(&pool, &[v3, v2, v2], &[library], "movies", policy)
            .await
            .unwrap();
    assert_eq!(pins.len(), 1);
    assert_eq!(pins[0].version_id, v2);
    // Every action locks the collection before the list.
    let mut barrier = pool.begin().await.unwrap();
    let pid: i32 =
        sqlx::query_scalar("SELECT pg_backend_pid() FROM external_lists WHERE id=$1 FOR UPDATE")
            .bind(list.id)
            .fetch_one(&mut *barrier)
            .await
            .unwrap();
    let members = [v2, v3];
    let (synced, ()) = tokio::join!(
        lists::publish_sync(
            &pool,
            &list,
            SyncChange::Fetched {
                misses: &[],
                items: &next,
                matched: 2,
                versions: Some(&members),
                at: chrono::Utc::now()
            }
        ),
        async {
            let (_, sql) = crate::common::wait_for_blocked_query(&mut barrier, pid)
                .await
                .unwrap();
            assert!(sql.contains("external_lists"), "{sql}");
            let unlocked =
                sqlx::query("SELECT id FROM collections WHERE id=$1 FOR UPDATE SKIP LOCKED")
                    .bind(target)
                    .fetch_optional(&mut *barrier)
                    .await
                    .unwrap();
            assert!(
                unlocked.is_none(),
                "sync must lock the collection before the list"
            );
            barrier.commit().await.unwrap();
        }
    );
    let (synced, count) = synced.unwrap();
    assert_eq!(count, Some(2));
    assert_eq!(synced.matched_entries, 2);
    assert!(synced.last_synced_at.is_some());
    assert!(matches!(
        collections::change_members(&pool, target, CollectionEdit::Add, &[v2]).await,
        Err(emby_db::DbError::Conflict(_))
    ));
    assert!(matches!(
        collections::change_members(&pool, target, CollectionEdit::Remove, &[v3]).await,
        Err(emby_db::DbError::Conflict(_))
    ));
    assert!(matches!(
        collections::update_manual_metadata(
            &pool,
            target,
            Some("manual"),
            None,
            false,
            None,
            None,
        )
        .await,
        Err(emby_db::DbError::Conflict(_))
    ));
    // A candidate can disappear after matching, before publication. Never
    // publish a partial membership or change the list snapshot in that case.
    assert!(matches!(
        lists::publish_sync(
            &pool,
            &synced,
            SyncChange::Fetched {
                misses: &[],
                items: &initial,
                matched: 2,
                versions: Some(&[v2, i64::MAX]),
                at: chrono::Utc::now()
            }
        )
        .await,
        Err(emby_db::DbError::Conflict(_))
    ));
    assert_eq!(
        items::query_ordered_version_ids(
            &pool,
            &items::ItemQuery {
                collection_id: Some(target),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
        members
    );
    assert_eq!(
        lists::get_by_id(&pool, list.id).await.unwrap().unwrap(),
        synced
    );
    // Stale success and stale error paths must not overwrite a newer result.
    assert!(matches!(
        lists::publish_sync(
            &pool,
            &list,
            SyncChange::Fetched {
                misses: &[],
                items: &[],
                matched: 0,
                versions: Some(&[]),
                at: chrono::Utc::now()
            }
        )
        .await,
        Err(emby_db::DbError::Conflict(_))
    ));
    assert!(matches!(
        lists::publish_sync(&pool, &list, SyncChange::Failed("old", None)).await,
        Err(emby_db::DbError::Conflict(_))
    ));
    // Duplicate positions force a failure after deleting the old entries.
    // The entire publication, including the preserved item IDs, must roll back.
    assert!(
        lists::publish_sync(
            &pool,
            &synced,
            SyncChange::Fetched {
                misses: &[],
                items: &[entry(1, "a"), entry(1, "b")],
                matched: 0,
                versions: Some(&[]),
                at: chrono::Utc::now()
            }
        )
        .await
        .is_err()
    );
    assert_eq!(
        lists::list_items(&pool, list.id)
            .await
            .unwrap()
            .iter()
            .map(|e| e.id)
            .collect::<Vec<_>>(),
        [id2, after[1].id]
    );
    assert_eq!(
        lists::get_by_id(&pool, list.id).await.unwrap().unwrap(),
        synced
    );
    let mut missing = synced.clone();
    missing.id = -1;
    assert!(
        lists::publish_sync(&pool, &missing, SyncChange::Failed("missing", None))
            .await
            .unwrap_err()
            .is_db_not_found()
    );
    assert_eq!(
        items::query_ordered_version_ids(
            &pool,
            &items::ItemQuery {
                collection_id: Some(target),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
        [v2, v3]
    );
    let update = lists::UpdateExternalList {
        local_matches: None,
        name: &name,
        provider: input.provider,
        source_url: "",
        source_list_id: "2",
        output_mode: input.output_mode,
        show_missing_items: false,
        collection_type: input.collection_type,
        source_library_ids: Some(&[library]),
        pinned_item_ids: &[],
        max_items: None,
        auto_refresh_hours: 24,
        enabled: true,
    };
    let reset = lists::update_and_reset_if_source_changed(&pool, &synced, &update, None, false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reset.last_sync_status, "pending");
    assert!(reset.last_synced_at.is_none());
    assert_eq!((reset.total_entries, reset.matched_entries), (0, 0));
    assert!(lists::list_items(&pool, list.id).await.unwrap().is_empty());
    // Corrupt legacy bindings must not delete private or ambiguous targets.
    sqlx::query("UPDATE collections SET user_id=$2 WHERE id=$1")
        .bind(target)
        .bind(user)
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        lists::delete_with_targets(&pool, list.id, true).await,
        Err(emby_db::DbError::ValidationError(_))
    ));
    sqlx::query("UPDATE collections SET user_id=NULL WHERE id=$1")
        .bind(target)
        .execute(&pool)
        .await
        .unwrap();
    let invalid = sqlx::query("UPDATE external_lists SET target_library_id=$2 WHERE id=$1")
        .bind(list.id)
        .bind(library)
        .execute(&pool)
        .await
        .unwrap_err();
    assert_eq!(
        invalid
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23514")
    );
    assert!(matches!(
        lists::set_targets(&pool, list.id, Some(library), Some(target)).await,
        Err(emby_db::DbError::Conflict(_))
    ));
    assert!(
        libraries::get_by_id(&pool, library)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        collections::get_by_id(&pool, target)
            .await
            .unwrap()
            .is_some()
    );
    let deleted = lists::delete_with_targets(&pool, list.id, true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(deleted.removed_collection_id, Some(target));
    assert_eq!(deleted.removed_collection_images, [target_cover]);
    assert!(lists::get_by_id(&pool, list.id).await.unwrap().is_none());
    assert!(
        collections::get_by_id(&pool, target)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(collections::delete(&pool, id).await.unwrap(), [cover]);
    collections::delete(&pool, other).await.unwrap();
    libraries::delete(&pool, library).await.unwrap();
    users::delete(&pool, user).await.unwrap();
}

async fn check_list_recovery(
    pool: &PgPool,
    template: &lists::NewExternalList<'_>,
) -> anyhow::Result<()> {
    use emby_db::repo::{
        external_lists::{SyncChange, recovery},
        settings,
    };

    let input = lists::NewExternalList {
        provider: "trakt_list",
        source_list_id: "movies/popular",
        output_mode: "virtual_library",
        pinned_item_ids: &[],
        ..template.clone()
    };
    let (list, _) = lists::insert_with_library(pool, &input).await?;
    let id = list.id;
    let message = format!("{}HTTP 401", lists::PERMANENT_ERROR_PREFIX);
    let failure = || SyncChange::Failed(&message, Some([5; 32]));
    let (failed, _) = lists::publish_sync(pool, &list, failure()).await?;
    assert!(recovery::failed_credentials(pool).await?.contains(&(
        id,
        "trakt_list".to_owned(),
        [5; 32]
    )));
    assert!(
        !lists::due_ids(pool, chrono::Utc::now())
            .await?
            .contains(&id)
    );
    let mut edit = lists::UpdateExternalList {
        local_matches: None,
        name: "Renamed",
        provider: input.provider,
        source_url: input.source_url,
        source_list_id: input.source_list_id,
        output_mode: input.output_mode,
        show_missing_items: true,
        collection_type: input.collection_type,
        source_library_ids: input.source_library_ids,
        pinned_item_ids: &[],
        max_items: None,
        auto_refresh_hours: 1,
        enabled: true,
    };
    let renamed = lists::update_and_reset_if_source_changed(pool, &failed, &edit, None, false)
        .await?
        .unwrap();
    assert!(lists::is_permanent_sync_error(&renamed));
    assert_eq!(recovery::failed_credential(pool, id).await?, Some([5; 32]));
    let (synced, _) = lists::publish_sync(
        pool,
        &renamed,
        SyncChange::Fetched {
            misses: &[[8; 32]],
            items: &[entry(1, "12")],
            matched: 0,
            versions: None,
            at: chrono::Utc::now(),
        },
    )
    .await?;
    assert_eq!(recovery::failed_credential(pool, id).await?, None);
    assert_eq!(recovery::enrichment_misses(pool, id).await?, [[8; 32]]);
    let (failed, _) = lists::publish_sync(pool, &synced, failure()).await?;
    edit.source_list_id = "movies/trending";
    let key = format!("external_lists.{id}.misses");
    let original = settings::get(pool, &key).await?.unwrap();
    settings::set(pool, &key, "{}").await?;
    assert!(
        lists::update_and_reset_if_source_changed(pool, &failed, &edit, None, false)
            .await
            .is_err()
    );
    assert_eq!(settings::get(pool, &key).await?.as_deref(), Some("{}"));
    assert_eq!(recovery::failed_credential(pool, id).await?, Some([5; 32]));
    settings::set(pool, &key, &original).await?;
    let reset = lists::update_and_reset_if_source_changed(pool, &failed, &edit, None, false)
        .await?
        .unwrap();
    assert_eq!(reset.last_sync_status, "pending");
    assert!(recovery::enrichment_misses(pool, id).await?.is_empty());
    assert_eq!(recovery::failed_credential(pool, id).await?, None);
    lists::publish_sync(pool, &reset, failure()).await?;
    lists::delete_with_targets(pool, id, true).await?;
    assert_eq!(recovery::failed_credential(pool, id).await?, None);
    Ok(())
}

async fn check_smart_membership_refresh(
    pool: &PgPool,
    rule: &emby_db::models::SmartCollectionRow,
    first: i64,
    second: i64,
) -> anyhow::Result<()> {
    let id = rule.collection_id;
    assert!(smart_collections::list_ids(pool).await?.contains(&id));
    let modified = collections::get_by_id(pool, id)
        .await?
        .unwrap()
        .date_modified;
    // A lost candidate must not publish a partial replacement or a sync timestamp.
    assert!(matches!(
        smart_collections::refresh_members(pool, rule, &[second, i64::MAX]).await,
        Err(emby_db::DbError::Conflict(_))
    ));
    let collection_members = async |col_id| {
        items::query_ordered_version_ids(
            pool,
            &items::ItemQuery {
                collection_id: Some(col_id),
                ..Default::default()
            },
        )
        .await
    };
    assert_eq!(collection_members(id).await?, [first, second]);
    let unchanged = smart_collections::get_by_collection_id(pool, id)
        .await?
        .unwrap();
    assert_eq!(unchanged.updated_at, rule.updated_at);
    assert_eq!(unchanged.last_synced_at, rule.last_synced_at);
    // The same ordered keys, including duplicates, are a membership no-op.
    assert!(!smart_collections::refresh_members(pool, rule, &[first, second, first]).await?);
    assert_eq!(
        collections::get_by_id(pool, id)
            .await?
            .unwrap()
            .date_modified,
        modified
    );
    let current = smart_collections::get_by_collection_id(pool, id)
        .await?
        .unwrap();
    assert!(smart_collections::refresh_members(pool, &current, &[second, first]).await?);
    let stale = smart_collections::publish(
        pool,
        smart_collections::CollectionDestination::Update(current),
        smart_collections::CollectionRule {
            name: "Stale edit",
            overview: None,
            update_overview: false,
            collection_type: "movies",
            config: &rule.config,
            ordered_version_ids: &[first, second],
        },
    )
    .await;
    assert!(matches!(stale, Err(emby_db::DbError::Conflict(_))));
    assert_eq!(collection_members(id).await?, [second, first]);
    let current = smart_collections::get_by_collection_id(pool, id)
        .await?
        .unwrap();
    assert!(smart_collections::refresh_members(pool, &current, &[]).await?);
    assert!(collection_members(id).await?.is_empty());
    assert_eq!(
        smart_collections::get_by_collection_id(pool, id)
            .await?
            .unwrap()
            .matched_count,
        0
    );
    Ok(())
}

// Exercise both lock orders against live PG19 backends. A blocked statement,
// not elapsed time, determines when to release each barrier.
async fn check_target_lock_order(pool: &PgPool, list: i64, library: i64) -> anyhow::Result<()> {
    use crate::common::wait_for_blocked_query;

    // The binder locks the target before waiting on the list. A deleting
    // transaction must wait on the library, then observe the committed binding.
    let mut barrier = pool.begin().await?;
    let pid: i32 =
        sqlx::query_scalar("SELECT pg_backend_pid() FROM external_lists WHERE id = $1 FOR UPDATE")
            .bind(list)
            .fetch_one(&mut *barrier)
            .await?;
    let (bound, result) =
        tokio::join!(lists::set_targets(pool, list, Some(library), None), async {
            let (binder, query) = wait_for_blocked_query(&mut barrier, pid).await?;
            assert!(
                query.contains("external_lists") && query.contains("FOR UPDATE"),
                "{query}"
            );
            let (deleted, released) = tokio::join!(libraries::delete(pool, library), async {
                let (_, query) = wait_for_blocked_query(&mut barrier, binder).await?;
                assert!(
                    query.contains("libraries") && query.contains("FOR UPDATE"),
                    "{query}"
                );
                barrier.commit().await?;
                anyhow::Ok(())
            });
            released?;
            assert!(matches!(deleted, Err(emby_db::DbError::ValidationError(_))));
            anyhow::Ok(())
        });
    result?;
    assert_eq!(bound?.target_library_id, Some(library));
    assert_eq!(
        lists::get_by_id(pool, list)
            .await?
            .unwrap()
            .target_library_id,
        Some(library)
    );
    lists::set_targets(pool, list, None, None).await?;

    // The delete is first in the library lock queue. A later bind must
    // fail explicitly on the vanished target, without changing the list.
    let mut barrier = pool.begin().await?;
    let pid: i32 =
        sqlx::query_scalar("SELECT pg_backend_pid() FROM libraries WHERE id = $1 FOR UPDATE")
            .bind(library)
            .fetch_one(&mut *barrier)
            .await?;
    let (deleted, result) = tokio::join!(libraries::delete(pool, library), async {
        let (deleter, _) = wait_for_blocked_query(&mut barrier, pid).await?;
        let (bound, released) =
            tokio::join!(lists::set_targets(pool, list, Some(library), None), async {
                let (_, query) = wait_for_blocked_query(&mut barrier, deleter).await?;
                assert!(
                    query.contains("libraries") && query.contains("FOR UPDATE"),
                    "{query}"
                );
                barrier.commit().await?;
                anyhow::Ok(())
            });
        released?;
        assert!(matches!(bound, Err(emby_db::DbError::NotFound(_))));
        anyhow::Ok(())
    });
    result?;
    deleted?;
    assert!(libraries::get_by_id(pool, library).await?.is_none());
    assert!(
        lists::get_by_id(pool, list)
            .await?
            .unwrap()
            .target_library_id
            .is_none()
    );
    Ok(())
}

async fn check_library_ownership(
    pool: &PgPool,
    template: &lists::NewExternalList<'_>,
) -> anyhow::Result<()> {
    use emby_core::virtual_library::VirtualLibraryConfig;
    use emby_db::{
        DbError,
        repo::smart_collections::{CollectionDestination, CollectionRule},
    };
    let name = format!("guard-{}", Uuid::new_v4());
    let input = lists::NewExternalList {
        name: &name,
        output_mode: "virtual_library",
        enabled: false,
        ..template.clone()
    };
    let invalid = lists::NewExternalList {
        pinned_item_ids: &[-1],
        ..input.clone()
    };
    let result = lists::insert_with_library(pool, &invalid).await;
    assert!(matches!(result, Err(DbError::ValidationError(_))));
    assert!(
        !lists::get_all(pool)
            .await?
            .iter()
            .any(|row| row.name == name)
    );

    let other = lists::insert(pool, &input).await?;
    let physical = insert_test_library(pool, &name, "movies").await;
    assert!(matches!(
        lists::set_targets(pool, other.id, Some(physical), None).await,
        Err(DbError::Conflict(_))
    ));
    let available: i64 = sqlx::query_scalar(
        "INSERT INTO libraries(name,type,kind) VALUES ($1,'movies','external') RETURNING id",
    )
    .bind(format!("available-{name}"))
    .fetch_one(pool)
    .await?;
    check_target_lock_order(pool, other.id, available).await?;

    let (owner, target) = lists::insert_with_library(pool, &input).await?;
    assert!(matches!(
        lists::rename_library(pool, owner.id, physical, "foreign").await,
        Err(DbError::Conflict(_))
    ));
    let renamed = lists::rename_library(pool, owner.id, target, "renamed").await?;
    assert_eq!(renamed.name, "renamed");
    assert_eq!(
        libraries::get_by_id(pool, target).await?.unwrap().name,
        "renamed"
    );
    assert!(matches!(
        lists::set_targets(pool, other.id, Some(target), None).await,
        Err(DbError::Conflict(_))
    ));
    let duplicate = sqlx::query("UPDATE external_lists SET target_library_id=$2 WHERE id=$1")
        .bind(other.id)
        .bind(target)
        .execute(pool)
        .await
        .unwrap_err();
    assert_eq!(
        duplicate
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23505")
    );
    lists::set_targets(pool, owner.id, None, None).await?;
    lists::set_targets(pool, other.id, Some(target), None).await?;
    let removed = lists::delete_with_targets(pool, owner.id, true)
        .await?
        .unwrap();
    assert!(removed.removed_library.is_none());
    assert_eq!(
        lists::get_by_id(pool, other.id)
            .await?
            .unwrap()
            .target_library_id,
        Some(target)
    );
    assert!(matches!(
        libraries::delete(pool, target).await,
        Err(DbError::ValidationError(_))
    ));
    lists::delete(pool, other.id).await?;
    libraries::delete(pool, target).await?;
    libraries::delete(pool, physical).await?;

    let mut options = json!({});
    VirtualLibraryConfig::write_into_library_options(
        &mut options,
        &VirtualLibraryConfig::default(),
    )?;
    let source = libraries::insert(pool, &name, "movies", &json!([]), &options).await?;
    let original = libraries::get_by_id(pool, source).await?.unwrap();
    let (edited, changed) = libraries::update_virtual_library(
        pool,
        source,
        "Edited",
        "movies",
        &VirtualLibraryConfig::default(),
    )
    .await?;
    assert!(changed);
    let stale = smart_collections::convert_virtual_library(
        pool,
        &original,
        CollectionDestination::reserve(pool).await?,
        CollectionRule {
            name: &name,
            overview: None,
            update_overview: false,
            collection_type: "movies",
            config: &options,
            ordered_version_ids: &[],
        },
    )
    .await;
    assert!(matches!(stale, Err(DbError::Conflict(_))));
    assert_eq!(
        libraries::get_by_id(pool, source).await?.as_ref(),
        Some(&edited)
    );

    // A missing adoption destination fails after the source deletion. Both
    // the source and its rule must still be visible after rollback.
    let result = smart_collections::convert_virtual_library(
        pool,
        &edited,
        CollectionDestination::Adopt(-1),
        CollectionRule {
            name: &name,
            overview: None,
            update_overview: false,
            collection_type: "movies",
            config: &options,
            ordered_version_ids: &[],
        },
    )
    .await;
    assert!(result.is_err());
    assert_eq!(
        libraries::get_by_id(pool, source).await?.unwrap().options,
        options
    );
    libraries::delete(pool, source).await?;
    Ok(())
}
