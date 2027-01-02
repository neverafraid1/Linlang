use super::*;

/// Count through the same visibility and favorite filters as BoxSet browsing.
/// A zero limit skips sorting, artwork and DTO projection.
pub(in crate::browse::items) async fn visible_collection_count(
    state: &Browse,
    viewer_user_id: Uuid,
    actor_is_admin: bool,
    bypass_user_scope: bool,
    is_favorite: Option<bool>,
    collection_ids: &[i64],
) -> AppResult<i32> {
    let (_, total) = emby_catalog::collections::browse(
        state.catalog_access(),
        &state.server_id,
        state.search_sort_flags().await,
        emby_catalog::collections::CollectionQuery {
            viewer_user_id,
            actor_is_admin,
            bypass_user_scope,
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

/// Decide whether a single-collection SQL lookup may skip the non-empty
/// visible-member filter without ever bypassing `Col::UserId` ownership
/// isolation on user-scoped routes.
///
/// - Unscoped global admin routes (`bypass_user_scope == true`) preserve global
///   admin visibility.
/// - User-scoped routes (`bypass_user_scope == false`) strictly deny private
///   collections owned by another user (`Some(owner)` where `owner != viewer_user_id`),
///   returning `None`.
/// - Once ownership is verified (`None` or `Some(viewer_user_id)`), an actual
///   administrator viewer (`viewer_is_admin == true`) may still inspect or
///   favorite an empty collection (`ChildCount == 0`), while non-admin viewers
///   retain `Some(false)` so library/policy/visible-member checks apply.
pub(in crate::browse::items) fn single_collection_sql_bypass(
    viewer_is_admin: bool,
    bypass_user_scope: bool,
    owner_user_id: Option<Uuid>,
    viewer_user_id: Uuid,
) -> Option<bool> {
    if bypass_user_scope {
        return Some(true);
    }
    if owner_user_id.is_some_and(|owner| owner != viewer_user_id) {
        return None;
    }
    Some(viewer_is_admin)
}

async fn resolve_single_collection_sql_bypass(
    state: &Browse,
    viewer_user_id: Uuid,
    actor_is_admin: bool,
    bypass_user_scope: bool,
    collection_id: i64,
) -> AppResult<Option<bool>> {
    if bypass_user_scope {
        return Ok(Some(true));
    }
    if !actor_is_admin {
        return Ok(Some(false));
    }
    let viewer_is_admin = UserAccessContext::load(state.catalog_access(), viewer_user_id)
        .await?
        .is_admin;
    if !viewer_is_admin {
        return Ok(Some(false));
    }
    let Some(collection) = emby_db::repo::collections::get_by_id(&state.db, collection_id).await?
    else {
        return Ok(None);
    };
    Ok(single_collection_sql_bypass(
        true,
        false,
        collection.user_id,
        viewer_user_id,
    ))
}

pub(in crate::browse::items) async fn collection_detail_item(
    state: &Browse,
    viewer_user_id: Uuid,
    actor_is_admin: bool,
    bypass_user_scope: bool,
    collection_id: i64,
) -> AppResult<Option<Value>> {
    let Some(effective_bypass) = resolve_single_collection_sql_bypass(
        state,
        viewer_user_id,
        actor_is_admin,
        bypass_user_scope,
        collection_id,
    )
    .await?
    else {
        return Ok(None);
    };
    let (collections, _) = crate::cover_generator::browse_collections(
        state.catalog_access(),
        &state.server_id,
        state.search_sort_flags().await,
        emby_catalog::collections::CollectionQuery {
            viewer_user_id,
            actor_is_admin,
            bypass_user_scope: effective_bypass,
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

pub(in crate::browse::items) async fn is_collection_visible_to_user(
    state: &Browse,
    viewer_user_id: Uuid,
    viewer_is_admin: bool,
    collection_id: i64,
) -> AppResult<bool> {
    let Some(effective_bypass) = resolve_single_collection_sql_bypass(
        state,
        viewer_user_id,
        viewer_is_admin,
        false,
        collection_id,
    )
    .await?
    else {
        return Ok(false);
    };
    Ok(visible_collection_count(
        state,
        viewer_user_id,
        viewer_is_admin,
        effective_bypass,
        None,
        &[collection_id],
    )
    .await?
        > 0)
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
            let filters = external_list_filters_from_items_query(q, query);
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
