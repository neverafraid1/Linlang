//! Emby list options and HTTP projection for external charts.
use super::ItemListOptions;
use crate::{AppResult, browse::Browse};
use emby_catalog::{
    access::UserAccessContext,
    charts::{
        ChartEntry, ChartQuery, ExternalListEvalFilters, build_virtual_external_item_json,
        resolve_external_list_for_library, select_chart_page,
    },
    projection::apply_image_options_to_values,
    user_data::ListUserData,
};
use emby_db::models::ExternalListRow;
use serde_json::Value;
use uuid::Uuid;
pub(crate) async fn evaluate_external_list_for_library(
    state: &Browse,
    library_id: i64,
    external_list_id: Option<i64>,
    access: &UserAccessContext,
    user_id: Uuid,
    filters: &ExternalListEvalFilters<'_>,
    options: ItemListOptions<'_>,
) -> AppResult<(Vec<Value>, i32)> {
    let pool = &state.db;
    let Some(list) = resolve_external_list_for_library(pool, library_id, external_list_id).await?
    else {
        return Ok((Vec::new(), 0));
    };
    if list
        .target_library_id
        .is_some_and(|id| !access.visible_library_ids.contains(&id))
    {
        return Ok((Vec::new(), 0));
    }
    let visible = emby_catalog::virtual_libraries::visible_physical_library_ids(
        pool,
        list.source_library_ids.as_deref(),
        access,
    )
    .await?;
    evaluate_external_list_page(state, &list, access, user_id, filters, options, &visible).await
}

pub(crate) async fn evaluate_external_list_page(
    state: &Browse,
    list: &ExternalListRow,
    access: &UserAccessContext,
    user_id: Uuid,
    filters: &ExternalListEvalFilters<'_>,
    options: ItemListOptions<'_>,
    visible_physical_ids: &[i64],
) -> AppResult<(Vec<Value>, i32)> {
    let (entries, total, preloaded) = select_chart_page(
        &state.db,
        list,
        ChartQuery {
            user_id,
            access,
            visible_physical_ids,
            fields: options.media_fields(None),
        },
        filters,
        state.search_sort_flags(),
    )
    .await?;
    let items =
        project_chart_page(state, user_id, access, preloaded.as_ref(), entries, options).await?;
    Ok((items, total))
}

async fn project_chart_page(
    state: &Browse,
    user_id: Uuid,
    access: &UserAccessContext,
    preloaded: Option<&ListUserData>,
    page_entries: Vec<ChartEntry>,
    options: ItemListOptions<'_>,
) -> AppResult<Vec<Value>> {
    let mut local_indices = Vec::new();
    let mut local_rows = Vec::new();
    let mut slots: Vec<Option<Value>> = vec![None; page_entries.len()];
    let server_id = state.server_id.as_str();
    let include_user_data = options.enable_user_data != Some(false);
    for (slot_idx, entry) in page_entries.into_iter().enumerate() {
        if let ChartEntry::Virtual(item) = entry {
            let mut value =
                build_virtual_external_item_json(server_id, &item, false, include_user_data);
            apply_image_options_to_values(
                std::slice::from_mut(&mut value),
                options.enable_images,
                options.enable_image_types,
                options.image_type_limit,
            );
            slots[slot_idx] = Some(value);
        } else if let ChartEntry::Local(row) = entry {
            local_indices.push(slot_idx);
            local_rows.push(*row);
        }
    }

    if !local_rows.is_empty() {
        let locals = options
            .finalize_rows(state, local_rows, user_id, &[], access, preloaded)
            .await?;
        for (idx, value) in local_indices.into_iter().zip(locals) {
            slots[idx] = Some(value);
        }
    }
    Ok(slots.into_iter().flatten().collect())
}
