use super::*;

/// Shared authorization check for collection-mode external lists, matching
/// `collections::browse_page` visibility semantics so restricted users with
/// zero visible items / libraries cannot enumerate hidden collection charts.
pub async fn external_collection_scope(
    pool: &emby_db::PgPool,
    user_id: Uuid,
    is_admin: bool,
    collection: &emby_db::models::CollectionRow,
    source_ids: Option<&[i64]>,
    access: &UserAccessContext,
) -> emby_db::DbResult<Option<Vec<i64>>> {
    let col_id = collection.id;
    let admin = is_admin || access.is_admin;
    if !admin && collection.user_id.is_some_and(|owner| owner != user_id) {
        return Ok(None);
    }
    let visible =
        crate::virtual_libraries::visible_physical_library_ids(pool, source_ids, access).await?;
    if admin {
        return Ok(Some(visible));
    }
    if visible.is_empty() {
        return Ok(None);
    }
    let page = emby_db::repo::collections::browse_page(
        pool,
        &emby_db::repo::collections::CollectionBrowseQuery {
            viewer_user_id: user_id,
            is_admin: false,
            visible_library_ids: &visible,
            policy: access.visibility_policy(),
            collection_ids: &[col_id],
            requested_item_ids: &[],
            exclude_tokens: &[],
            include_user_data: false,
            is_favorite: None,
            search_term: None,
            enable_chinese_search: false,
            enable_pinyin_sort: false,
            name_starts_with: None,
            name_starts_with_or_greater: None,
            name_less_than: None,
            sort_by: None,
            sort_order: None,
            start_index: 0,
            limit: Some(0),
        },
    )
    .await?;
    Ok((page.total_count > 0).then_some(visible))
}

/// Single authoritative ACL gate for external-list virtual item detail reads
/// and cached/proxied poster/backdrop serving.
///
/// Authorizes the requested virtual item against the effective visible ranked
/// chart membership (accounting for `collection_type`, pins, local content
/// dedup, hidden-local suppression, `max_items` window, and rejecting obsolete
/// missing-item IDs once the title is represented locally — even for admins).
pub async fn can_access_external_list_virtual_item(
    service: AccessService<'_>,
    user_id: Uuid,
    is_admin: bool,
    item: &ExternalListItemRow,
    list: &emby_db::repo::external_lists::ExternalListAccess,
) -> emby_db::DbResult<bool> {
    if !list.show_missing_items {
        return Ok(false);
    }
    if !matching::collection_type_allows(
        &list.collection_type,
        canonical_external_media_type(&item.media_type),
    ) {
        return Ok(false);
    }
    let access = UserAccessContext::load(service, user_id).await?;
    let policy = access.visibility_policy();
    if !virtual_entry_allowed_by_policy(&item.media_type, policy) {
        return Ok(false);
    }
    let visible_physical = match list.output_mode.as_str() {
        "virtual_library" => {
            let Some(lib_id) = list.target_library_id else {
                return Ok(false);
            };
            if !access.visible_library_ids.contains(&lib_id) {
                return Ok(false);
            }
            crate::virtual_libraries::physical_library_ids(
                service.db,
                list.source_library_ids.as_deref(),
                Some(&access),
                None,
            )
            .await?
        }
        "collection" => {
            if !list.has_synced {
                return Ok(false);
            }
            let Some(id) = list.target_collection_id else {
                return Ok(false);
            };
            let Some(collection) = emby_db::repo::collections::get_by_id(service.db, id).await?
            else {
                return Ok(false);
            };
            let Some(visible) = external_collection_scope(
                service.db,
                user_id,
                is_admin,
                &collection,
                list.source_library_ids.as_deref(),
                &access,
            )
            .await?
            else {
                return Ok(false);
            };
            visible
        }
        _ => return Ok(false),
    };
    let ranked = matching::ranked_items_for_spec(
        service.db,
        matching::ChartRankSpec {
            id: item.list_id,
            collection_type: &list.collection_type,
            max_items: list.max_items,
            show_missing_items: list.show_missing_items,
            source_library_ids: list.source_library_ids.as_deref(),
            pinned_item_ids: &list.pinned_item_ids,
        },
        &visible_physical,
        Some(&access),
    )
    .await?;
    Ok(ranked
        .iter()
        .any(|entry| entry.local.is_none() && entry.id == item.id))
}
