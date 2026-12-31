use super::*;

#[derive(Deserialize, Serialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub struct LatestQuery {
    pub(in crate::browse::items) parent_id: Option<String>,
    pub(in crate::browse::items) include_item_types: Option<String>,
    #[serde(deserialize_with = "emby_dto::paging::empty_i64_as_none")]
    pub(in crate::browse::items) limit: Option<i64>,
    pub(in crate::browse::items) fields: Option<String>,
    pub(in crate::browse::items) enable_images: Option<bool>,
    pub(in crate::browse::items) enable_image_types: Option<String>,
    #[serde(deserialize_with = "emby_dto::paging::empty_i32_as_none")]
    pub(in crate::browse::items) image_type_limit: Option<i32>,
    pub(in crate::browse::items) enable_user_data: Option<bool>,
    pub(in crate::browse::items) group_items: Option<bool>,
    pub(in crate::browse::items) is_played: Option<bool>,
}

impl LatestQuery {
    fn list_options(&self) -> ItemListOptions<'_> {
        ItemListOptions {
            projection: ItemProjection::Latest,
            fields: self.fields.as_deref(),
            enable_images: self.enable_images,
            enable_image_types: self.enable_image_types.as_deref(),
            image_type_limit: self.image_type_limit,
            enable_user_data: self.enable_user_data,
            include_tv_counts: true,
        }
    }
}

const LATEST_MAX_LIMIT: i64 = 1_000;

fn latest_virtual_types(include_item_types: Option<&str>, group_items: bool) -> Vec<String> {
    let mut types = Vec::new();
    for item_type in canonical_item_types(include_item_types) {
        let mapped = if group_items && item_type == "Episode" {
            "Series".into()
        } else {
            item_type
        };
        if !types.contains(&mapped) {
            types.push(mapped);
        }
    }
    types
}

#[allow(clippy::too_many_arguments)]
async fn configure_latest_virtual_library_query(
    pool: &emby_db::PgPool,
    library: &emby_db::models::LibraryRow,
    config: &emby_core::virtual_library::VirtualLibraryConfig,
    access: &UserAccessContext,
    user_id: Uuid,
    include_item_types: Option<&str>,
    group_items: bool,
    query: &mut ItemQuery,
) -> emby_db::DbResult<()> {
    let mapped_types = latest_virtual_types(include_item_types, group_items);
    if mapped_types.len() == 1 {
        query.item_type = mapped_types.into_iter().next();
    } else if !mapped_types.is_empty() {
        query.item_types = Some(mapped_types);
    }
    emby_catalog::virtual_libraries::apply_virtual_library_to_item_query(
        pool,
        library,
        config,
        access,
        Some(user_id),
        query,
        false,
    )
    .await
}

fn configure_latest_physical_query(
    library_type: Option<&str>,
    parent: Option<&emby_db::repo::items::TvFolder>,
    include_item_types: Option<&str>,
    group_items: bool,
    query: &mut ItemQuery,
) -> bool {
    let requested_types = csv_values(include_item_types);
    let item_types = latest_item_types(
        library_type,
        parent.is_some(),
        &requested_types,
        group_items,
    );
    if item_types.is_empty() {
        return false;
    }
    if !(group_items && parent.is_some())
        && item_types.iter().any(|item_type| item_type == "Series")
    {
        query.sort_by = Some("DateLastContentAdded,DateCreated".into());
    }
    if item_types.len() == 1 {
        query.item_type = item_types.into_iter().next();
    } else if !item_types.is_empty() {
        query.item_types = Some(item_types);
    }
    if let Some(folder) = parent {
        if group_items {
            let series = if folder.r#type == "Series" {
                Some(folder.id)
            } else {
                folder.series_id
            };
            let Some(series) = series else { return false };
            query.ids = Some(vec![series]);
        } else if folder.r#type == "Series" {
            query.series_id = Some(folder.id);
        } else {
            query.parent_id = Some(folder.id);
        }
    }
    true
}

#[allow(clippy::too_many_arguments)]
async fn latest_external_list_items(
    state: &Browse,
    library_id: i64,
    external_list_id: Option<i64>,
    access: &UserAccessContext,
    user_id: Uuid,
    q: &LatestQuery,
    group_items: bool,
    limit: i64,
) -> AppResult<Vec<Value>> {
    let mapped_types = latest_virtual_types(q.include_item_types.as_deref(), group_items);
    let filters = emby_catalog::charts::ExternalListEvalFilters {
        include_item_types: mapped_types,
        is_played: q.is_played,
        start_index: 0,
        limit: Some(limit),
        ..Default::default()
    };
    let (items, _) = crate::browse::charts::evaluate_external_list_for_library(
        state,
        library_id,
        external_list_id,
        access,
        user_id,
        &filters,
        q.list_options(),
    )
    .await?;
    Ok(items)
}

pub async fn get_latest_items(
    state: Browse,
    auth: AuthenticatedUser,
    user_id_str: String,
    q: LatestQuery,
) -> AppResult<Value> {
    let pool = &state.db;
    let user_id = authorized_item_path_user_id(&auth, &user_id_str)?;
    let limit = q
        .limit
        .unwrap_or(LATEST_MAX_LIMIT)
        .clamp(0, LATEST_MAX_LIMIT);
    let mut query = ItemQuery {
        enable_pinyin_sort: state.search_sort_flags().await.enable_pinyin_sort,
        user_id: Some(user_id),
        sort_by: Some("DateCreated".into()),
        sort_order: Some("Descending".into()),
        limit: Some(limit),
        collapse_media_versions: true,
        skip_total_count: true,
        is_played: q.is_played,
        ..Default::default()
    };
    let access = UserAccessContext::load(state.catalog_access(), user_id).await?;
    access.apply_to_item_query(&mut query);
    let mut library_type = None;
    let mut virtual_library = None;
    let mut tv_parent_id = None;
    if let Some(parent_id) = parse_optional_parent_id(q.parent_id.as_deref())? {
        if let Some(library) = emby_db::repo::libraries::get_by_id(pool, parent_id).await? {
            if emby_db::repo::libraries::is_boxsets_library(&library) {
                return Ok(Value::Array(Vec::new()));
            }
            if let Some(config) = library.virtual_library_config()? {
                virtual_library = Some((library, config));
            } else {
                library_type = Some(library.r#type);
                query.library_id = Some(parent_id);
            }
        } else {
            tv_parent_id = Some(parent_id);
        }
    }
    let group_items = q.group_items.unwrap_or(true);
    let is_virtual = virtual_library.is_some();
    if let Some((ref vlib, ref vcfg)) = virtual_library {
        if vcfg.mode == emby_core::virtual_library::VirtualLibraryMode::ExternalList {
            let items = latest_external_list_items(
                &state,
                vlib.id,
                vcfg.external_list_id,
                &access,
                user_id,
                &q,
                group_items,
                limit,
            )
            .await?;
            return Ok(Value::Array(items));
        }
        configure_latest_virtual_library_query(
            pool,
            vlib,
            vcfg,
            &access,
            user_id,
            q.include_item_types.as_deref(),
            group_items,
            &mut query,
        )
        .await?;
    }
    let options = q.list_options();
    // Grouped requests return the series and never inherit parent images.
    let tv_folder = match tv_parent_id {
        Some(id) => {
            let Some(folder) = crate::browse::parent::visible_tv_folder(
                &state,
                id,
                &access,
                !group_items && options.load_images(),
            )
            .await?
            else {
                return Ok(Value::Array(Vec::new()));
            };
            Some(folder)
        }
        None => None,
    };
    if !is_virtual
        && !configure_latest_physical_query(
            library_type.as_deref(),
            tv_folder.as_deref(),
            q.include_item_types.as_deref(),
            group_items,
            &mut query,
        )
    {
        return Ok(Value::Array(Vec::new()));
    }
    let mut page_query = query;
    page_query.fields = options.media_fields(Some(&page_query));
    let result = emby_db::repo::items::query_items(pool, &page_query).await?;
    let items = options
        .finalize_rows(
            &state,
            result.items,
            user_id,
            tv_folder.as_slice(),
            &access,
            None,
        )
        .await?;
    Ok::<_, AppError>(Value::Array(items))
}
