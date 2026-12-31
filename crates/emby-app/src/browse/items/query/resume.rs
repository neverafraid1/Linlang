use super::*;

use emby_catalog::feeds::{RESUME_MAX_LIMIT, resume_limit};

pub async fn get_resume_items(
    state: Browse,
    auth: AuthenticatedUser,
    user_id_str: String,
    q: ItemsQuery,
) -> AppResult<Value> {
    let user_id = authorized_item_path_user_id(&auth, &user_id_str)?;
    let start = q.start_index.unwrap_or(0).max(0);
    let take = resume_limit(q.limit.unwrap_or(RESUME_MAX_LIMIT));
    let parent_id = parse_optional_parent_id(q.parent_id.as_deref())?;
    let mut include_types: Vec<String> = csv_values(q.include_item_types.as_deref())
        .into_iter()
        .map(|value| value.to_ascii_lowercase())
        .collect();
    if intersect_media_types(&mut include_types, q.media_types.as_deref(), true) {
        return Ok(empty_items_value());
    }
    let include_types_opt = (!include_types.is_empty()).then_some(include_types);
    let access = UserAccessContext::load(state.catalog_access(), user_id).await?;
    let (effective_library_ids, effective_parent_id, scoped_entity_ids) =
        match emby_catalog::virtual_libraries::resolve_virtual_library_scope(
            &state.db,
            parent_id,
            &access,
            user_id,
            None,
            state.search_sort_flags().await.enable_pinyin_sort,
        )
        .await?
        {
            emby_catalog::virtual_libraries::ResolvedVirtualScope::Physical => {
                (access.visible_library_ids.clone(), parent_id, None)
            }
            emby_catalog::virtual_libraries::ResolvedVirtualScope::Empty => {
                return Ok(empty_items_value());
            }
            emby_catalog::virtual_libraries::ResolvedVirtualScope::UnboundedRule {
                effective_library_ids,
                query,
                ..
            } => {
                let playable_ids = query
                    .expand_resumable_playable_entity_ids(
                        &state.db,
                        user_id,
                        &effective_library_ids,
                        access.visibility_policy(),
                    )
                    .await?;
                if playable_ids.is_empty() {
                    return Ok(empty_items_value());
                }
                (effective_library_ids, None, Some(playable_ids))
            }
            emby_catalog::virtual_libraries::ResolvedVirtualScope::Materialized(scope) => {
                let playable_ids = emby_db::repo::items::expand_playable_scope_entity_ids(
                    &state.db,
                    &scope.matched_entity_ids,
                    &scope.effective_library_ids,
                    access.visibility_policy(),
                )
                .await?;
                if playable_ids.is_empty() {
                    return Ok(empty_items_value());
                }
                (scope.effective_library_ids, None, Some(playable_ids))
            }
        };
    // Resume membership and positions follow the last committed progress.
    let options = ItemListOptions {
        projection: ItemProjection::Browse,
        fields: q.fields.as_deref(),
        enable_images: q.enable_images,
        enable_image_types: q.enable_image_types.as_deref(),
        image_type_limit: q.image_type_limit,
        enable_user_data: q.enable_user_data,
        include_tv_counts: false,
    };
    let (ordered_rows, total) = resume_item_page(
        &state.db,
        user_id,
        &access,
        ResumePage {
            library_ids: &effective_library_ids,
            parent_id: effective_parent_id,
            scoped_entity_ids: scoped_entity_ids.as_deref(),
            include_types: include_types_opt.as_deref(),
            start,
            limit: take,
            enable_total_record_count: q.enable_total_record_count,
            fields: options.media_fields(None),
        },
    )
    .await?;
    let items = options
        .finalize_rows(&state, ordered_rows, user_id, &[], &access, None)
        .await?;
    Ok(json!({
        "Items": items,
        "TotalRecordCount": total_record_count(&q, total)
    }))
}
