use super::*;

/// Count through the same visibility and favorite filters as BoxSet browsing.
/// A zero limit skips sorting, artwork and DTO projection.
pub(in crate::browse::items) async fn visible_collection_count(
    state: &Browse,
    viewer_user_id: Uuid,
    is_admin: bool,
    is_favorite: Option<bool>,
    collection_ids: &[i64],
) -> AppResult<i32> {
    let (_, total) = emby_catalog::collections::browse(
        state.catalog_access(),
        &state.server_id,
        state.search_sort_flags().await,
        emby_catalog::collections::CollectionQuery {
            viewer_user_id,
            actor_is_admin: is_admin,
            bypass_user_scope: is_admin,
            include_user_data: false,
            is_favorite,
            start_index: 0,
            limit: Some(0),
            list_item_ids: &[],
            collection_ids,
            extra: &BoxSetBrowseFilters::default(),
            search_term: None,
            sort_by: None,
            sort_order: None,
            projection: ItemProjection::Browse,
            fields: None,
            enable_images: None,
            enable_image_types: None,
            image_type_limit: None,
        },
    )
    .await?;
    Ok(total)
}

pub(in crate::browse::items) async fn collection_detail_item(
    state: &Browse,
    viewer_user_id: Uuid,
    is_admin: bool,
    collection_id: i64,
) -> AppResult<Option<Value>> {
    let (collections, _) = crate::cover_generator::browse_collections(
        state.catalog_access(),
        &state.server_id,
        state.search_sort_flags().await,
        emby_catalog::collections::CollectionQuery {
            viewer_user_id,
            actor_is_admin: is_admin,
            bypass_user_scope: is_admin,
            include_user_data: true,
            is_favorite: None,
            start_index: 0,
            limit: None,
            list_item_ids: &[],
            collection_ids: &[collection_id],
            extra: &BoxSetBrowseFilters::default(),
            search_term: None,
            sort_by: None,
            sort_order: None,
            projection: ItemProjection::Detail,
            fields: None,
            enable_images: None,
            enable_image_types: None,
            image_type_limit: None,
        },
    )
    .await?;
    Ok(collections.into_iter().next())
}

pub(in crate::browse::items) async fn library_detail_item(
    state: &Browse,
    viewer_user_id: Uuid,
    library_id: i64,
) -> AppResult<Option<Value>> {
    let pool = &state.db;
    let visible = visible_library_ids(state.catalog_access(), viewer_user_id).await?;
    if !visible.contains(&library_id) {
        return Ok(None);
    }
    let Some(library) = emby_db::repo::libraries::get_by_id(pool, library_id).await? else {
        return Ok(None);
    };
    let primary_tag = library_primary_image_tags(pool, &[library.id])
        .await?
        .remove(&library.id);
    let child_count =
        library_root_child_counts(state, viewer_user_id, std::slice::from_ref(&library))
            .await?
            .remove(&library.id)
            .unwrap_or(0);
    let mut item = emby_catalog::libraries::collection_folder_base_item(
        &state.server_id,
        &library,
        primary_tag,
        true,
    );
    if let Some(object) = item.as_object_mut() {
        object.insert("ChildCount".into(), json!(child_count));
    }
    crate::cover_generator::filter_library_tags(
        pool,
        viewer_user_id,
        std::slice::from_mut(&mut item),
    )
    .await?;
    Ok(Some(item))
}

pub(in crate::browse::items) async fn collection_child_items(
    state: &Browse,
    collection: &emby_db::models::CollectionRow,
    access: &UserAccessContext,
    viewer_user_id: Uuid,
    is_admin: bool,
    q: &ItemsQuery,
    mut query: ItemQuery,
) -> AppResult<(Vec<Value>, i32)> {
    let pool = &state.db;
    let options = ItemListOptions {
        projection: ItemProjection::Browse,
        fields: q.fields.as_deref(),
        enable_images: q.enable_images,
        enable_image_types: q.enable_image_types.as_deref(),
        image_type_limit: q.image_type_limit,
        enable_user_data: q.enable_user_data,
        include_tv_counts: true,
    };
    let collection_id = collection.id;
    match emby_catalog::collections::resolve_collection_child_scope(
        pool,
        collection,
        access,
        viewer_user_id,
        is_admin,
    )
    .await?
    {
        emby_catalog::collections::CollectionChildScope::ExternalChart {
            list,
            visible_library_ids,
        } => {
            if query.force_empty {
                return Ok((Vec::new(), 0));
            }
            let (filters, force_empty) = external_list_filters_from_items_query(q, &query)?;
            if force_empty {
                return Ok((Vec::new(), 0));
            }
            return crate::browse::charts::evaluate_external_list_page(
                state,
                &list,
                access,
                viewer_user_id,
                &filters,
                options,
                &visible_library_ids,
            )
            .await;
        }
        emby_catalog::collections::CollectionChildScope::ExternalScoped(visible_library_ids) => {
            query.library_ids = Some(match query.library_ids.take() {
                Some(existing) => existing
                    .into_iter()
                    .filter(|id| visible_library_ids.contains(id))
                    .collect(),
                None => visible_library_ids,
            });
        }
        emby_catalog::collections::CollectionChildScope::Standard => {}
    }
    query.collection_id = Some(collection_id);
    query.user_id = Some(viewer_user_id);
    query.fields = options.media_fields(Some(&query));
    let result = emby_db::repo::items::query_items(pool, &query).await?;
    let items = options
        .finalize_rows(state, result.items, viewer_user_id, &[], access, None)
        .await?;
    Ok((items, result.total_count as i32))
}

pub(in crate::browse::items) use emby_catalog::collections::BoxSetBrowseFilters;
