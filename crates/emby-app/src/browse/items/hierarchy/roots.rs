use super::*;

pub(in crate::browse::items) fn is_root_items_request(query: &ItemsQuery, recursive: bool) -> bool {
    !recursive
        && query.ids.is_none()
        && query
            .search_term
            .as_deref()
            .is_none_or(|value| value.trim().is_empty())
        && query.person_ids.is_none()
        && query.persons.is_none()
        && query.is_played.is_none()
        && query.is_favorite.is_none()
        && query.is_hd.is_none()
        && query.is_locked.is_none()
        && query.any_provider_id_equals.is_none()
        && query.years.is_none()
        && query.has_tmdb_id.is_none()
        && query.has_tvdb_id.is_none()
        && query.has_imdb_id.is_none()
        && query.has_overview.is_none()
        && query.has_official_rating.is_none()
        && query.has_parental_rating.is_none()
        && query.is_special_season.is_none()
        && query.is_unaired.is_none()
        && query.has_subtitles.is_none()
        && query.min_premiere_date.is_none()
        && query.max_premiere_date.is_none()
        && query.name_less_than.is_none()
        && query.parent_index_number.is_none()
        && query.audio_codecs.is_none()
        && query.subtitle_codecs.is_none()
}

/// A user-scoped non-recursive request is a browse of the user's library
/// roots. Emby ignores regular item filters in this shape; only an explicit
/// child scope or `Ids` item selection turns it into an item query.
pub(in crate::browse::items) fn is_user_root_items_request(
    query: &ItemsQuery,
    recursive: bool,
) -> bool {
    !recursive && query.ids.is_none()
}

/// User roots ignore item filters. Global roots contain only Folder entries,
/// and a nonempty include list takes precedence over both IsFolder and excludes.
pub(in crate::browse::items) fn root_accepts_folders(
    query: &ItemsQuery,
    is_user_context: bool,
) -> bool {
    if is_user_context {
        return true;
    }
    let included = csv_values(query.include_item_types.as_deref());
    if !included.is_empty() {
        return included
            .iter()
            .any(|kind| kind.eq_ignore_ascii_case("Folder"));
    }
    query.is_folder.unwrap_or(true)
        && !crate::browse::params::has_item_filter(query.exclude_item_types.as_deref(), "Folder")
}

/// Projects the minimal DTO that Emby returns when a virtual root is selected
/// through the unscoped `Ids` query. It is intentionally not the richer
/// user-root detail DTO used by `/Users/{UserId}/Items/{Id}`.
pub(in crate::browse::items) fn selected_system_root_items(
    state: &Browse,
    requested_ids: &[RequestedItemId],
    query: &ItemsQuery,
) -> Vec<Value> {
    let requested_fields = requested_fields(query.fields.as_deref());
    let mut seen = HashSet::new();
    let mut items = requested_ids
        .iter()
        .filter_map(|requested| match requested {
            RequestedItemId::SystemRoot(root)
                if seen.insert(root.id()) && system_root_matches_items_query(*root, query) =>
            {
                let mut item = Map::new();
                item.insert("Name".into(), json!(root.name()));
                item.insert("ServerId".into(), json!(state.server_id));
                item.insert("Id".into(), json!(root.id()));
                item.insert("IsFolder".into(), json!(true));
                item.insert("Type".into(), json!(root.item_type()));
                if requested_fields.contains("candownload") {
                    item.insert("CanDownload".into(), json!(false));
                }
                item.insert("ImageTags".into(), json!({}));
                item.insert("BackdropImageTags".into(), json!([]));
                Some(Value::Object(item))
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    apply_image_options_to_values(
        &mut items,
        query.enable_images,
        query.enable_image_types.as_deref(),
        query.image_type_limit,
    );
    items
}

pub(in crate::browse::items) fn system_root_matches_items_query(
    root: SystemRootItem,
    query: &ItemsQuery,
) -> bool {
    if query
        .search_term
        .as_deref()
        .is_some_and(|value| !value.trim().is_empty())
        || requested_is_folder(query) == Some(false)
    {
        return false;
    }

    let include_types = csv_values(query.include_item_types.as_deref());
    if !include_types.is_empty()
        && !include_types
            .iter()
            .any(|item_type| item_type.eq_ignore_ascii_case(root.item_type()))
    {
        return false;
    }

    !csv_values(query.exclude_item_types.as_deref())
        .iter()
        .any(|item_type| item_type.eq_ignore_ascii_case(root.item_type()))
}

pub(in crate::browse::items) async fn root_items_response(
    state: &Browse,
    visibility_user_id: Uuid,
    requested_user_context: bool,
    root_mode: RootBrowseMode,
    q: &ItemsQuery,
) -> AppResult<Value> {
    let is_user_context = match root_mode {
        RootBrowseMode::Default => requested_user_context,
        RootBrowseMode::AggregateFolder => false,
        RootBrowseMode::UserRootFolder => true,
    };
    let include_user_data = requested_user_context && q.enable_user_data != Some(false);
    let (items, total) = root_folder_items(
        state,
        visibility_user_id,
        is_user_context,
        include_user_data,
        q,
    )
    .await?;
    let total = root_total_record_count(q, total, items.len(), is_user_context);
    Ok(json!({
        "Items": items,
        "TotalRecordCount": total,
    }))
}

async fn root_folder_items(
    state: &Browse,
    visibility_user_id: Uuid,
    is_user_context: bool,
    include_user_data: bool,
    q: &ItemsQuery,
) -> AppResult<(Vec<Value>, i32)> {
    let libraries = load_visible_libraries(&state.libraries, visibility_user_id).await?;
    if !root_accepts_folders(q, is_user_context) {
        return Ok((Vec::new(), 0));
    }
    let total = libraries.len();
    let start = q.start_index.unwrap_or(0).max(0) as usize;
    let take = q.limit.unwrap_or(total as i64).max(0) as usize;
    let page_libraries: Vec<_> = libraries.into_iter().skip(start).take(take).collect();
    if page_libraries.is_empty() {
        return Ok((Vec::new(), total as i32));
    }
    let requested_fields = requested_fields(q.fields.as_deref());
    let primary_image_tags = if crate::browse::image_requested(
        q.enable_images,
        q.enable_image_types.as_deref(),
        q.image_type_limit,
        "Primary",
    ) {
        library_primary_image_tags(
            &state.db,
            &page_libraries
                .iter()
                .map(|library| library.id)
                .collect::<Vec<_>>(),
        )
        .await?
    } else {
        HashMap::new()
    };
    let root_child_counts = if requested_fields.contains("childcount") {
        library_root_child_counts(state, visibility_user_id, &page_libraries).await?
    } else {
        HashMap::new()
    };

    let mut items = Vec::with_capacity(page_libraries.len());
    for library in page_libraries {
        let mut item = Map::new();
        item.insert("Name".into(), json!(library.name));
        item.insert("ServerId".into(), json!(state.server_id));
        item.insert("Id".into(), json!(library.id.to_string()));
        item.insert("IsFolder".into(), json!(true));
        item.insert(
            "Type".into(),
            json!(if is_user_context {
                "CollectionFolder"
            } else {
                "Folder"
            }),
        );
        // The generic root path still presents libraries as folders, but
        // Emby includes their stable library identity and collection type in
        // both generic and user-scoped responses.
        item.insert("Guid".into(), json!(library.id.to_string()));
        if !library.r#type.is_empty() && library.r#type != "mixed" {
            item.insert("CollectionType".into(), json!(library.r#type));
        }
        if requested_fields.contains("candownload") {
            item.insert("CanDownload".into(), json!(false));
        }
        if requested_fields.contains("childcount") {
            item.insert(
                "ChildCount".into(),
                json!(root_child_counts.get(&library.id).copied().unwrap_or(0)),
            );
        }
        if include_user_data {
            let user_data = if is_user_context {
                json!({
                    "PlaybackPositionTicks": 0,
                    "IsFavorite": false,
                    "Played": false,
                })
            } else {
                json!({
                    "PlaybackPositionTicks": 0,
                    "PlayCount": 0,
                    "IsFavorite": false,
                    "Played": false,
                })
            };
            item.insert("UserData".into(), user_data);
        }
        if q.enable_images != Some(false) {
            let image_tags = primary_image_tags
                .get(&library.id)
                .map(|tag| json!({ "Primary": tag }))
                .unwrap_or_else(|| json!({}));
            item.insert("ImageTags".into(), image_tags);
            item.insert("BackdropImageTags".into(), json!([]));
        }
        items.push(Value::Object(item));
    }
    apply_image_options_to_values(
        &mut items,
        q.enable_images,
        q.enable_image_types.as_deref(),
        q.image_type_limit,
    );
    crate::cover_generator::filter_library_tags(&state.db, visibility_user_id, &mut items).await?;
    Ok((items, total as i32))
}

async fn rule_library_child_query(
    state: &Browse,
    visibility_user_id: Uuid,
    access: &emby_catalog::access::UserAccessContext,
    library: &emby_db::models::LibraryRow,
    config: &emby_core::virtual_library::VirtualLibraryConfig,
    visible_sources: &[(i64, String)],
) -> AppResult<ItemQuery> {
    let mut query = ItemQuery {
        enable_pinyin_sort: state.search_sort_flags().await.enable_pinyin_sort,
        user_id: Some(visibility_user_id),
        limit: Some(0),
        ..Default::default()
    };
    access.apply_to_item_query(&mut query);
    let sources = emby_catalog::virtual_libraries::select_physical_source_ids(
        visible_sources,
        &config.source_library_ids,
        &library.r#type,
    );
    emby_catalog::virtual_libraries::apply_rules(
        &state.db,
        library.id,
        &library.r#type,
        config,
        sources,
        Some(visibility_user_id),
        &mut query,
        false,
    )
    .await?;
    Ok(query)
}

pub(in crate::browse::items) async fn library_root_child_counts(
    state: &Browse,
    visibility_user_id: Uuid,
    libraries: &[emby_db::models::LibraryRow],
) -> AppResult<HashMap<i64, i64>> {
    if libraries.is_empty() {
        return Ok(HashMap::new());
    }
    let access =
        emby_catalog::access::UserAccessContext::load(state.catalog_access(), visibility_user_id)
            .await?;
    let mut physical_libraries = Vec::new();
    let mut rule_libraries = Vec::new();
    let mut chart_bindings = HashMap::new();
    let mut boxsets_libraries = Vec::new();
    for library in libraries {
        if emby_db::repo::libraries::is_boxsets_library(library) {
            boxsets_libraries.push(library);
        } else if let Some(config) = library.virtual_library_config()? {
            if config.mode == emby_core::virtual_library::VirtualLibraryMode::ExternalList {
                chart_bindings.insert(library.id, config.external_list_id);
            } else {
                rule_libraries.push((library, config));
            }
        } else {
            physical_libraries.push(library);
        }
    }

    let mut result =
        emby_catalog::charts::library_chart_counts(&state.db, &chart_bindings, &access).await?;
    let library_ids: Vec<_> = physical_libraries
        .iter()
        .map(|library| library.id)
        .collect();
    let counts = emby_db::repo::items::get_library_root_entity_counts(
        &state.db,
        &library_ids,
        access.visibility_policy(),
    )
    .await?;
    for library in physical_libraries {
        let (movies, series, roots) = counts.get(&library.id).copied().unwrap_or_default();
        let count = match library.r#type.as_str() {
            "movies" => movies,
            "tvshows" => series,
            _ => roots,
        };
        result.insert(library.id, count);
    }
    if !rule_libraries.is_empty() {
        // A rule may include physical libraries outside the current root page.
        let sources =
            emby_catalog::virtual_libraries::visible_physical_library_sources(&state.db, &access)
                .await?;
        let mut queries = Vec::with_capacity(rule_libraries.len());
        for (library, config) in rule_libraries {
            if !access.visible_library_ids.contains(&library.id) {
                result.insert(library.id, 0);
                continue;
            }
            let query = rule_library_child_query(
                state,
                visibility_user_id,
                &access,
                library,
                &config,
                &sources,
            )
            .await?;
            queries.push((library.id, query));
        }
        result.extend(emby_db::repo::items::count_rule_libraries(&state.db, queries).await?);
    }
    if !boxsets_libraries.is_empty() {
        let count = i64::from(
            visible_collection_count(state, visibility_user_id, false, false, None, &[]).await?,
        );
        for library in boxsets_libraries {
            result.insert(library.id, count);
        }
    }
    Ok(result)
}

// ── 用户根目录 ────────────────────────────────────────────────

pub async fn get_user_root(
    state: Browse,
    auth: AuthenticatedUser,
    user_id_str: String,
) -> AppResult<Value> {
    let user_id = authorized_item_path_user_id(&auth, &user_id_str)?;

    user_root_item_value(&state, user_id).await
}

pub(in crate::browse::items) async fn root_library_summary(
    state: &Browse,
    user_id: Uuid,
) -> AppResult<(usize, String)> {
    let libs = load_visible_libraries(&state.libraries, user_id).await?;
    let date_created = libs
        .iter()
        .map(|lib| lib.created_at)
        .min()
        .unwrap_or_else(chrono::Utc::now)
        .format("%Y-%m-%dT%H:%M:%S.0000000Z")
        .to_string();

    Ok((libs.len(), date_created))
}

async fn system_root_item_value(
    state: &Browse,
    user_id: Uuid,
    id: &str,
    name: &str,
    item_type: &str,
    presentation_seed: &str,
    display_seed: &str,
) -> AppResult<Value> {
    let (child_count, date_created) = root_library_summary(state, user_id).await?;

    Ok(json!({
        "Name": name,
        "ServerId": state.server_id,
        "Id": id,
        "Etag": stable_tag("root:etag"),
        "DateCreated": date_created,
        "DateModified": "0001-01-01T00:00:00.0000000Z",
        "CanDelete": false,
        "CanDownload": false,
        "PresentationUniqueKey": stable_tag(presentation_seed),
        "SortName": name,
        "ForcedSortName": name,
        "ExternalUrls": [],
        "Taglines": [],
        "RemoteTrailers": [],
        "ProviderIds": {},
        "IsFolder": true,
        "Type": item_type,
        "UserData": {
            "PlaybackPositionTicks": 0,
            "IsFavorite": false,
            "Played": false,
        },
        "ChildCount": child_count,
        "DisplayPreferencesId": stable_tag(display_seed),
        "ImageTags": {},
        "BackdropImageTags": [],
        "LockedFields": [],
        "LockData": false,
    }))
}

pub(in crate::browse::items) async fn user_root_item_value(
    state: &Browse,
    user_id: Uuid,
) -> AppResult<Value> {
    system_root_item_value(
        state,
        user_id,
        "2",
        "Media Folders",
        "UserRootFolder",
        "root:presentation",
        "root:display",
    )
    .await
}

pub(in crate::browse::items) async fn aggregate_root_item_value(
    state: &Browse,
    user_id: Uuid,
) -> AppResult<Value> {
    system_root_item_value(
        state,
        user_id,
        "1",
        "root",
        "AggregateFolder",
        "aggregate-root:presentation",
        "aggregate-root:display",
    )
    .await
}
