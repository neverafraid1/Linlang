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
            visible_library_ids: &access.visible_library_ids,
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
/// and proxied poster/backdrop serving.
pub async fn can_access_external_list_virtual_item(
    service: AccessService<'_>,
    user_id: Uuid,
    is_admin: bool,
    list: &emby_db::repo::external_lists::ExternalListAccess,
) -> emby_db::DbResult<bool> {
    if !list.show_missing_items {
        return Ok(false);
    }
    match list.output_mode.as_str() {
        "virtual_library" => {
            let Some(lib_id) = list.target_library_id else {
                return Ok(false);
            };
            can_access_library(service, user_id, lib_id).await
        }
        "collection" => {
            let Some(id) = list.target_collection_id else {
                return Ok(false);
            };
            let Some(collection) = emby_db::repo::collections::get_by_id(service.db, id).await?
            else {
                return Ok(false);
            };
            let access = UserAccessContext::load(service, user_id).await?;
            if is_admin || access.is_admin {
                return Ok(true);
            }
            Ok(external_collection_scope(
                service.db,
                user_id,
                is_admin,
                &collection,
                list.source_library_ids.as_deref(),
                &access,
            )
            .await?
            .is_some())
        }
        _ => Ok(false),
    }
}
