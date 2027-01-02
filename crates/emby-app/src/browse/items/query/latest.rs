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

pub(crate) struct LatestLibraryRequest<'a> {
    pub library: &'a emby_db::models::LibraryRow,
    pub access: &'a UserAccessContext,
    pub user_id: Uuid,
    pub include_item_types: Option<&'a str>,
    pub is_played: Option<bool>,
    pub group_items: bool,
    pub start_index: i64,
    pub limit: i64,
    pub skip_total_count: bool,
    pub options: ItemListOptions<'a>,
}

/// Shared single-library Latest orchestration for both `/Users/{Id}/Items/Latest`
/// and Home section `latestmedia:{library_id}` (TV show folding, physical
/// libraries, smart/rule virtual libraries, and external-list virtual libraries).
pub(crate) async fn latest_library_items(
    state: &Browse,
    req: LatestLibraryRequest<'_>,
) -> AppResult<(Vec<Value>, i32)> {
    let pool = &state.db;
    if emby_db::repo::libraries::is_boxsets_library(req.library) {
        return Ok((Vec::new(), 0));
    }
    let virtual_config = req.library.virtual_library_config()?;
    if let Some(ref vcfg) = virtual_config
        && vcfg.mode == emby_core::virtual_library::VirtualLibraryMode::ExternalList
    {
        let filters = emby_catalog::charts::ExternalListEvalFilters {
            include_item_types: latest_virtual_types(req.include_item_types, req.group_items),
            is_played: req.is_played,
            start_index: req.start_index,
            limit: Some(req.limit),
            ..Default::default()
        };
        return crate::browse::charts::evaluate_external_list_for_library(
            state,
            req.library.id,
            vcfg.external_list_id,
            req.access,
            req.user_id,
            &filters,
            req.options,
        )
        .await;
    }

    let mut query = ItemQuery {
        enable_pinyin_sort: state.search_sort_flags().await.enable_pinyin_sort,
        user_id: Some(req.user_id),
        sort_by: Some("DateCreated".into()),
        sort_order: Some("Descending".into()),
        start_index: req.start_index,
        limit: Some(req.limit),
        collapse_media_versions: true,
        skip_total_count: req.skip_total_count,
        is_played: req.is_played,
        ..Default::default()
    };
    req.access.apply_to_item_query(&mut query);
    if let Some(ref vcfg) = virtual_config {
        configure_latest_virtual_library_query(
            pool,
            req.library,
            vcfg,
            req.access,
            req.user_id,
            req.include_item_types,
            req.group_items,
            &mut query,
        )
        .await?;
    } else {
        if !req.access.visible_library_ids.contains(&req.library.id) {
            return Ok((Vec::new(), 0));
        }
        query.library_id = Some(req.library.id);
        query.library_ids = None;
        if !configure_latest_physical_query(
            Some(&req.library.r#type),
            None,
            req.include_item_types,
            req.group_items,
            &mut query,
        ) {
            return Ok((Vec::new(), 0));
        }
    }
    query.fields = req.options.media_fields(Some(&query));
    let result = emby_db::repo::items::query_items(pool, &query).await?;
    let items = req
        .options
        .finalize_rows(state, result.items, req.user_id, &[], req.access, None)
        .await?;
    Ok((items, result.total_count as i32))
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
    let group_items = q.group_items.unwrap_or(true);
    let access = UserAccessContext::load(state.catalog_access(), user_id).await?;
    let options = q.list_options();

    let tv_folder = match parse_optional_parent_id(q.parent_id.as_deref())? {
        Some(parent_id) => {
            if let Some(library) = emby_db::repo::libraries::get_by_id(pool, parent_id).await? {
                let (items, _) = latest_library_items(
                    &state,
                    LatestLibraryRequest {
                        library: &library,
                        access: &access,
                        user_id,
                        include_item_types: q.include_item_types.as_deref(),
                        is_played: q.is_played,
                        group_items,
                        start_index: 0,
                        limit,
                        skip_total_count: true,
                        options,
                    },
                )
                .await?;
                return Ok(Value::Array(items));
            }
            // Grouped requests return the series and never inherit parent images.
            let Some(folder) = crate::browse::parent::visible_tv_folder(
                &state,
                parent_id,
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
    access.apply_to_item_query(&mut query);
    if !configure_latest_physical_query(
        None,
        tv_folder.as_deref(),
        q.include_item_types.as_deref(),
        group_items,
        &mut query,
    ) {
        return Ok(Value::Array(Vec::new()));
    }
    query.fields = options.media_fields(Some(&query));
    let result = emby_db::repo::items::query_items(pool, &query).await?;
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
