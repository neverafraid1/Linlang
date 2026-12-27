//! SeaORM Batch 2 Task 6 (`collections`, `smart_collections`, `external_lists`) PostgreSQL 18 integration regressions.

use crate::common::{empty_media_insert, insert_test_library, test_pool, unique_tmdb_id};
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
    let cover = add_cover(&pool, id).await;
    collections::set_favorite(&pool, user, id, true)
        .await
        .unwrap();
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
    assert_eq!(
        collections::upsert_tmdb_collection(&pool, &tmdb, "A", None, &[v3])
            .await
            .unwrap(),
        (other, false)
    );
    assert_eq!(
        collections::get_item_ids(&pool, other).await.unwrap(),
        [v2, v3]
    );
    let scope = collections::PublicCollectionSampleScope {
        allowed_library_ids: Some(&[library]),
        blocked_tags: &["hidden".into()],
        ..Default::default()
    };
    assert_eq!(
        collections::list_non_empty_public_collection_item_ids(&pool, &scope, 1)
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
        let page = collections::browse_page_in_scope(&pool, &query, Some(&[library]), None)
            .await
            .unwrap();
        assert_eq!(page.total_count, total);
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].collection.id, expected);
        assert_eq!(page.items[0].is_favorite, expected == id);
        assert_eq!(page.items[0].visible_child_count, 2);
        if favorite == Some(false) {
            collections::set_favorite(&pool, user, other, false)
                .await
                .unwrap();
            let explicit = collections::browse_page(&pool, &query).await.unwrap();
            assert_eq!(explicit.total_count, 1);
            assert_eq!(explicit.items[0].collection.id, other);
            assert!(!explicit.items[0].is_favorite);
        }
    }
    let matched = smart_collections::create_adopted_atomic(
        &pool,
        id,
        &name,
        Some("smart"),
        true,
        "movies",
        &json!({}),
        &[v3, v2, v3],
    )
    .await
    .unwrap();
    assert_eq!(matched, 2);
    assert_eq!(
        collections::get_item_ids(&pool, id).await.unwrap(),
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
        source_library_ids: &[library],
        pinned_item_ids: &[v2],
        max_items: None,
        auto_refresh_hours: 24,
        enabled: true,
    };
    let (list, target) = lists::insert_with_collection(&pool, &input, None, None, false)
        .await
        .unwrap();
    assert_eq!(list.target_collection_id, Some(target));
    assert!(
        lists::list_due_for_refresh(&pool, chrono::Utc::now())
            .await
            .unwrap()
            .iter()
            .any(|due| due.id == list.id)
    );
    let target_cover = add_cover(&pool, target).await;
    let localized = |position, tmdb: &str| lists::UpsertExternalListItem {
        overview: Some(format!("简介-{tmdb}")),
        poster_url: Some(format!("/{tmdb}.jpg")),
        genres: json!(["剧情"]),
        ..entry(position, tmdb)
    };
    let initial = [localized(1, "1"), localized(2, &indexed)];
    lists::replace_items(&pool, list.id, &initial)
        .await
        .unwrap();
    let before = lists::list_items(&pool, list.id).await.unwrap();
    assert_eq!(before.len(), 2);
    let (id1, id2) = (before[0].id, before[1].id);
    assert!(id2 > id1);
    lists::replace_items(&pool, list.id, &[entry(1, &indexed), entry(2, &fallback)])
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

    // Only the normalized index can match v2, and only JSON can match v3.
    sqlx::query(
        "INSERT INTO media_entity_provider_ids (entity_id, library_id, media_type, provider, external_id)
         SELECT id, library_id, type, 'Tmdb', provider_ids->>'Tmdb'
         FROM media_entities WHERE primary_version_id = $1",
    )
    .bind(v2)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("UPDATE media_entities SET provider_ids = '{}' WHERE primary_version_id = $1")
        .bind(v2)
        .execute(&pool)
        .await
        .unwrap();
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

    let (synced, count) = lists::complete_sync_and_replace_collection(
        &pool,
        list.id,
        "ok",
        None,
        2,
        2,
        Some(chrono::Utc::now()),
        Some((target, &[v2, v3])),
    )
    .await
    .unwrap();
    assert_eq!(count, Some(2));
    assert_eq!(synced.matched_entries, 2);
    assert!(synced.last_synced_at.is_some());
    // A missing list fails the final write and must roll back the replacement.
    assert!(
        lists::complete_sync_and_replace_collection(
            &pool,
            -1,
            "ok",
            None,
            0,
            0,
            None,
            Some((target, &[]))
        )
        .await
        .unwrap_err()
        .is_db_not_found()
    );
    assert_eq!(
        collections::get_item_ids(&pool, target).await.unwrap(),
        [v2, v3]
    );
    let update = lists::UpdateExternalList {
        name: &name,
        provider: input.provider,
        source_url: "",
        source_list_id: "2",
        output_mode: input.output_mode,
        show_missing_items: false,
        collection_type: input.collection_type,
        source_library_ids: &[library],
        pinned_item_ids: &[],
        max_items: None,
        auto_refresh_hours: 24,
        enabled: true,
    };
    let reset = lists::update_and_reset_if_source_changed(&pool, list.id, &update, true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reset.last_sync_status, "pending");
    assert!(reset.last_synced_at.is_none());
    assert_eq!((reset.total_entries, reset.matched_entries), (0, 0));
    assert!(lists::list_items(&pool, list.id).await.unwrap().is_empty());
    let deleted = lists::delete_with_collection_target(&pool, list.id, true)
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
