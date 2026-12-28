use super::*;

/// Count through the same visibility and favorite filters as BoxSet browsing.
/// A zero limit skips sorting, artwork and DTO projection.
pub(in crate::routes::items) async fn visible_collection_count(
    state: &ApiState,
    viewer_user_id: Uuid,
    is_admin: bool,
    is_favorite: Option<bool>,
    collection_ids: &[i64],
) -> ApiResult<i32> {
    let (_, total) = emby_catalog::collections::browse(
        state.catalog_access(),
        &state.config.server_id,
        state.search_sort_flags().await,
        emby_catalog::collections::CollectionQuery {
            viewer_user_id,
            is_admin,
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

pub(in crate::routes::items) async fn collection_detail_item(
    state: &ApiState,
    viewer_user_id: Uuid,
    is_admin: bool,
    collection_id: i64,
) -> ApiResult<Option<Value>> {
    let (collections, _) = emby_catalog::collections::browse(
        state.catalog_access(),
        &state.config.server_id,
        state.search_sort_flags().await,
        emby_catalog::collections::CollectionQuery {
            viewer_user_id,
            is_admin,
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

pub(in crate::routes::items) async fn library_detail_item(
    state: &ApiState,
    viewer_user_id: Uuid,
    library_id: i64,
) -> ApiResult<Option<Value>> {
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
        &state.config.server_id,
        &library,
        primary_tag,
        true,
    );
    if let Some(object) = item.as_object_mut() {
        object.insert("ChildCount".into(), json!(child_count));
    }
    Ok(Some(item))
}

pub(in crate::routes::items) async fn collection_child_items(
    state: &ApiState,
    collection: &emby_db::models::CollectionRow,
    access: &UserAccessContext,
    viewer_user_id: Uuid,
    is_admin: bool,
    q: &ItemsQuery,
    mut query: ItemQuery,
) -> ApiResult<(Vec<Value>, i32)> {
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
    if let Some((ext_list, visible)) = emby_catalog::collections::visible_chart_for_collection(
        pool,
        collection,
        access,
        viewer_user_id,
        is_admin,
    )
    .await?
    {
        if query.force_empty {
            return Ok((Vec::new(), 0));
        }
        let (filters, force_empty) = external_list_filters_from_items_query(q, &query)?;
        if force_empty {
            return Ok((Vec::new(), 0));
        }
        return crate::catalog::charts::evaluate_external_list_page(
            state,
            &ext_list,
            access,
            viewer_user_id,
            &filters,
            options,
            &visible,
        )
        .await;
    }
    query.collection_id = Some(collection_id);
    query.user_id = Some(viewer_user_id);
    query.lite_projection = options.can_use_lite_projection();
    let result = emby_db::repo::items::query_items(pool, &query).await?;
    let items = options
        .finalize_rows(state, result.items, viewer_user_id, None, access, None)
        .await?;
    Ok((items, result.total_count as i32))
}

pub(in crate::routes::items) use emby_catalog::collections::BoxSetBrowseFilters;
