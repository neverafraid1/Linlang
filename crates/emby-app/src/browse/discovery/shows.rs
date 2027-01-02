use super::*;
use emby_db::repo::items::{EpisodeAnchor, query_anchored_episode_page, query_episode_page};

const NEXT_UP_MAX_LIMIT: i64 = 1_000;
const VIRTUAL_EPISODES_MAX_LIMIT: i64 = 1_000;

pub async fn get_next_up(
    state: Browse,
    auth: AuthenticatedUser,
    q: BrowseQuery,
) -> AppResult<Value> {
    let pool = &state.db;
    let limit = q
        .limit
        .unwrap_or(NEXT_UP_MAX_LIMIT)
        .clamp(0, NEXT_UP_MAX_LIMIT);
    let start = q.start_index.unwrap_or(0).max(0);
    let series_id = q
        .series_id
        .as_deref()
        .map(str::trim)
        .filter(|id| !id.is_empty());
    if let Some(series_id) = series_id
        && !is_well_formed_media_id(series_id)
    {
        return Err(AppError::InvalidMediaId);
    }

    let user_id = next_up_user_id(&state, &auth, q.user_id.as_deref()).await?;

    // A resolved Series narrows Next Up to that show's remaining episodes;
    // omitting SeriesId (or supplying another well-formed ID) returns the
    // global one-per-series Next Up feed.
    let selected_series_id = match series_id.and_then(parse_media_id) {
        Some(item_id) => (emby_db::repo::items::item_type_for_version(pool, item_id)
            .await?
            .as_deref()
            == Some("Series"))
        .then_some(item_id),
        None => None,
    };

    let access = UserAccessContext::load(state.catalog_access(), user_id).await?;
    let mut rule = None;
    let (effective_library_ids, allowed_series_ids) = if let Some(parent_id) = q
        .parent_id
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        validate_recommendation_parent_id(parent_id)?;
        if let Some(resolved) = parse_media_id(parent_id) {
            use emby_catalog::virtual_libraries::ResolvedVirtualScope as Scope;
            match emby_catalog::virtual_libraries::resolve_virtual_library_scope(
                pool,
                Some(resolved),
                &access,
                user_id,
                Some(vec!["series".into()]),
                state.search_sort_flags().await.enable_pinyin_sort,
            )
            .await?
            {
                Scope::UnboundedRule {
                    effective_library_ids,
                    query,
                    ..
                } => {
                    if let Some(series_id) = selected_series_id
                        && !query.contains_series(pool, series_id).await?
                    {
                        return Ok(empty_items_value());
                    }
                    rule = Some(query);
                    (effective_library_ids, None)
                }
                Scope::Materialized(scope) => {
                    (scope.effective_library_ids, Some(scope.matched_version_ids))
                }
                Scope::Empty => return Ok(empty_items_value()),
                Scope::Physical if access.visible_library_ids.contains(&resolved) => {
                    (vec![resolved], None)
                }
                Scope::Physical if emby_db::repo::libraries::exists(pool, resolved).await? => {
                    return Ok(empty_items_value());
                }
                Scope::Physical => (access.visible_library_ids.clone(), None),
            }
        } else {
            (access.visible_library_ids.clone(), None)
        }
    } else {
        (access.visible_library_ids.clone(), None)
    };
    if effective_library_ids.is_empty()
        || allowed_series_ids.as_ref().is_some_and(Vec::is_empty)
        || selected_series_id
            .zip(allowed_series_ids.as_ref())
            .is_some_and(|(id, allowed)| !allowed.contains(&id))
    {
        return Ok(empty_items_value());
    }
    let policy = access.visibility_policy();
    let options = q.list_options(ItemProjection::Suggestions, false);
    let fields = options.media_fields(None);
    let (next_up_rows, total) = match (selected_series_id, rule) {
        (Some(series_id), _) => {
            next_up_episode_rows_with_policy(
                pool,
                user_id,
                &effective_library_ids,
                series_id,
                policy,
                start,
                limit,
                q.enable_total_record_count != Some(false),
                fields,
            )
            .await?
        }
        (None, Some(rule)) => {
            emby_catalog::feeds::next_up_rule_episode_rows(
                pool,
                &rule,
                user_id,
                start,
                limit,
                q.enable_total_record_count != Some(false),
                fields,
            )
            .await?
        }
        (None, None) => {
            next_up_global_scoped_episode_rows_with_policy(
                pool,
                user_id,
                &effective_library_ids,
                allowed_series_ids.as_deref(),
                policy,
                start,
                limit,
                q.enable_total_record_count != Some(false),
                fields,
            )
            .await?
        }
    };
    let items = options
        .finalize_rows(&state, next_up_rows, user_id, &[], &access, None)
        .await?;
    Ok(json!({
        "Items": items,
        "TotalRecordCount": total
    }))
}

async fn next_up_user_id(
    state: &Browse,
    auth: &AuthenticatedUser,
    requested: Option<&str>,
) -> AppResult<Uuid> {
    // An authenticated user's token is authoritative when UserId is omitted.
    // Yamby uses this form even for administrators; requiring the redundant
    // query value turns a valid home/show request into a 500.
    let Some(requested) = requested.map(str::trim).filter(|value| !value.is_empty()) else {
        return Ok(auth.user_id);
    };
    if !auth.is_admin {
        return Ok(auth.user_id);
    }
    let user_id = Uuid::parse_str(requested).map_err(|_| AppError::InvalidMediaId)?;
    if !emby_db::repo::users::exists(&state.db, user_id).await? {
        return Err(AppError::MissingObject);
    }
    Ok(user_id)
}

pub async fn get_missing_episodes(
    state: Browse,
    auth: AuthenticatedUser,
    q: BrowseQuery,
) -> AppResult<Value> {
    virtual_episode_response(&state, &auth, &q, VirtualEpisodeKind::Missing).await
}

pub async fn get_upcoming(
    state: Browse,
    auth: AuthenticatedUser,
    q: BrowseQuery,
) -> AppResult<Value> {
    virtual_episode_response(&state, &auth, &q, VirtualEpisodeKind::Upcoming).await
}

async fn load_virtual_episode_page(
    state: &Browse,
    user_id: Uuid,
    access: &UserAccessContext,
    parent_id: Option<&str>,
    base_query: emby_db::repo::episode_catalog::VirtualEpisodeQuery,
) -> AppResult<Option<emby_db::repo::PagedResult<VirtualEpisode>>> {
    use emby_catalog::virtual_libraries::{ResolvedVirtualScope, virtual_scope_for_library};
    use emby_db::repo::episode_catalog::{
        virtual_episode_page_for_virtual_rule, virtual_episode_page_scoped,
    };

    let policy = access.visibility_policy();
    let Some(parent_id) = parent_id.map(str::trim).filter(|value| !value.is_empty()) else {
        return Ok(Some(
            virtual_episode_page_scoped(
                &state.db,
                &access.visible_library_ids,
                None,
                policy,
                base_query,
            )
            .await?,
        ));
    };
    if !is_well_formed_media_id(parent_id) {
        return Err(AppError::InvalidMediaId);
    }
    if let Some(resolved) = parse_media_id(parent_id)
        && let Some(library) = emby_db::repo::libraries::get_by_id(&state.db, resolved).await?
    {
        if let Some(config) = library.virtual_library_config()? {
            return match virtual_scope_for_library(
                &state.db,
                &library,
                &config,
                access,
                user_id,
                Some(vec!["series".into()]),
                state.search_sort_flags().await.enable_pinyin_sort,
            )
            .await?
            {
                ResolvedVirtualScope::UnboundedRule {
                    effective_library_ids,
                    query: rule_query,
                    ..
                } => Ok(Some(
                    virtual_episode_page_for_virtual_rule(
                        &state.db,
                        &effective_library_ids,
                        &rule_query,
                        policy,
                        base_query,
                    )
                    .await?,
                )),
                ResolvedVirtualScope::Materialized(scope) => Ok(Some(
                    virtual_episode_page_scoped(
                        &state.db,
                        &scope.effective_library_ids,
                        Some(&scope.matched_entity_ids),
                        policy,
                        base_query,
                    )
                    .await?,
                )),
                ResolvedVirtualScope::Empty | ResolvedVirtualScope::Physical => Ok(None),
            };
        }
        if !access.visible_library_ids.contains(&library.id) {
            return Ok(None);
        }
        return Ok(Some(
            virtual_episode_page_scoped(&state.db, &[library.id], None, policy, base_query).await?,
        ));
    }

    let series_row = require_show_series(state, parent_id, access, false).await?;
    let mut series_query = base_query;
    series_query.series_id = Some(series_row.id);
    Ok(Some(
        virtual_episode_page_scoped(
            &state.db,
            &access.visible_library_ids,
            None,
            policy,
            series_query,
        )
        .await?,
    ))
}

async fn virtual_episode_response(
    state: &Browse,
    auth: &AuthenticatedUser,
    q: &BrowseQuery,
    kind: VirtualEpisodeKind,
) -> AppResult<Value> {
    let user_id = user_id_from_query(auth, q.user_id.as_deref())?;
    let access = UserAccessContext::load(state.catalog_access(), user_id).await?;
    // Missing and Upcoming always use aired order, independent of browse sorting.
    let options = q.list_options(ItemProjection::ShowBrowse, false);
    let image_requested = |kind| {
        crate::browse::image_requested(
            options.enable_images,
            options.enable_image_types,
            options.image_type_limit,
            kind,
        )
    };
    let base_query = emby_db::repo::episode_catalog::VirtualEpisodeQuery {
        series_id: None,
        kind,
        start_index: q.start_index.unwrap_or(0).max(0),
        limit: Some(
            q.limit
                .unwrap_or(VIRTUAL_EPISODES_MAX_LIMIT)
                .clamp(0, VIRTUAL_EPISODES_MAX_LIMIT),
        ),
        include_total: q.enable_total_record_count != Some(false),
        primary_image: image_requested("Primary"),
        thumb_image: image_requested("Thumb"),
    };
    let Some(page) =
        load_virtual_episode_page(state, user_id, &access, q.parent_id.as_deref(), base_query)
            .await?
    else {
        return Ok(empty_items_value());
    };
    let items: Vec<_> = page
        .items
        .into_iter()
        .map(|entry| virtual_episode_dto(state, entry))
        .collect();
    Ok(json!({
        "Items": items,
        "TotalRecordCount": page.total_count
    }))
}

/// Virtual episodes deliberately have no local ID, file or playback fields.
fn virtual_episode_dto(state: &Browse, row: VirtualEpisode) -> Value {
    let series_id = row.series_id.to_string();
    let mut item = json!({
        "ServerId": state.server_id,
        "PremiereDate": emby_catalog::presentation::emby_date(row.premiere_date),
        "IndexNumber": row.episode_number,
        "ParentIndexNumber": row.season_number,
        "ProviderIds": {},
        "Type": "Episode",
        "SeriesName": row.series_name,
        "SeriesId": series_id,
        "LocationType": "Virtual",
    });
    if let Some(name) = row.name {
        item["Name"] = name.into();
    }
    if let Some(overview) = row.overview {
        item["Overview"] = overview.into();
    }
    if let Some(year) = row.production_year {
        item["ProductionYear"] = year.into();
    }
    if let Some(tag) = row.series_primary_tag {
        item["SeriesPrimaryImageTag"] = tag.into();
    }
    if let Some(tag) = row.series_thumb_tag {
        item["ParentThumbItemId"] = series_id.into();
        item["ParentThumbImageTag"] = tag.into();
    }
    item
}

pub async fn get_seasons(
    state: Browse,
    auth: AuthenticatedUser,
    id: String,
    q: BrowseQuery,
) -> AppResult<Value> {
    let user_id = user_id_from_query(&auth, q.user_id.as_deref())?;
    let access = UserAccessContext::load(state.catalog_access(), user_id).await?;
    let list_options = q.list_options(ItemProjection::ShowBrowse, true);
    let series_row = require_show_series(&state, &id, &access, list_options.load_images()).await?;
    let series_id = series_row.id;
    let (sort_by, sort_order) = show_sort_options(&q);
    let SearchSortFlags {
        enable_chinese_search,
        enable_pinyin_sort,
    } = state.search_sort_flags().await;
    let mut query = ItemQuery {
        series_id: Some(series_id),
        item_type: Some("Season".into()),
        sort_by: Some(sort_by),
        sort_order: Some(sort_order),
        enable_chinese_search,
        enable_pinyin_sort,
        start_index: q.start_index.unwrap_or(0),
        limit: Some(normalize_http_items_limit(q.limit)),
        skip_total_count: q.enable_total_record_count == Some(false),
        collapse_media_versions: true,
        ..Default::default()
    };
    access.apply_to_item_query(&mut query);
    apply_show_item_filters(&q, &mut query, user_id)?;
    query.fields = list_options.media_fields(Some(&query));
    let result = emby_db::repo::items::query_items(&state.db, &query).await?;
    let items = list_options
        .finalize_rows(
            &state,
            result.items,
            user_id,
            std::slice::from_ref(&series_row),
            &access,
            None,
        )
        .await?;
    let total = browse_total_record_count(&q, result.total_count as i32);
    Ok(json!({
        "Items": items,
        "TotalRecordCount": total
    }))
}

fn episode_window_anchors(q: &BrowseQuery) -> (Option<i64>, Option<i64>) {
    let start_item_id = q
        .start_item_id
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .and_then(parse_media_id);
    let adjacent_to_id = if start_item_id.is_none() {
        q.adjacent_to
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .and_then(parse_media_id)
    } else {
        None
    };
    (start_item_id, adjacent_to_id)
}

const SHOW_EPISODES_CACHE_TTL: Duration = Duration::from_secs(60);

fn hash_opt_bool(hasher: &mut sha2::Sha256, value: Option<bool>) {
    hasher.update([match value {
        None => 0,
        Some(false) => 1,
        Some(true) => 2,
    }]);
}

fn hash_opt_str(hasher: &mut sha2::Sha256, value: Option<&str>) {
    match value {
        None => hasher.update([0]),
        Some(s) => {
            hasher.update([1]);
            hasher.update((s.len() as u64).to_le_bytes());
            hasher.update(s.as_bytes());
        }
    }
}

fn hash_sorted_library_ids(hasher: &mut sha2::Sha256, ids: &[i64]) {
    hasher.update((ids.len() as u64).to_le_bytes());
    if ids.windows(2).all(|pair| pair[0] <= pair[1]) {
        for &id in ids {
            hasher.update(id.to_le_bytes());
        }
    } else if ids.len() <= 64 {
        let mut buf = [0i64; 64];
        buf[..ids.len()].copy_from_slice(ids);
        buf[..ids.len()].sort_unstable();
        for &id in &buf[..ids.len()] {
            hasher.update(id.to_le_bytes());
        }
    } else {
        let mut sorted = ids.to_vec();
        sorted.sort_unstable();
        for id in sorted {
            hasher.update(id.to_le_bytes());
        }
    }
}

pub(super) fn show_episodes_cache_key(
    user_id: Uuid,
    path_item_id: i64,
    q: &BrowseQuery,
    enable_pinyin_sort: bool,
    access: &UserAccessContext,
) -> Option<String> {
    let BrowseQuery {
        user_id: _,
        series_id: _,
        category_limit: _,
        item_limit: _,
        inherit_from_parent: _,
        search_term,
        start_item_id,
        adjacent_to,
        parent_id,
        ids,
        exclude_item_ids,
        filters,
        is_played,
        is_favorite,
        has_overview,
        has_subtitles,
        is_special_season,
        season_id,
        season,
        sort_by,
        sort_order,
        start_index,
        limit,
        fields,
        enable_images,
        enable_image_types,
        image_type_limit,
        enable_user_data,
        enable_total_record_count,
    } = q;
    if access.visibility_policy().is_restricted()
        || search_term
            .as_deref()
            .is_some_and(|value| !value.trim().is_empty())
        || start_item_id.is_some()
        || adjacent_to.is_some()
        || parent_id
            .as_deref()
            .is_some_and(|value| !value.trim().is_empty())
        || has_nonempty_csv_value(ids.as_deref())
        || has_nonempty_csv_value(exclude_item_ids.as_deref())
        || filters
            .as_deref()
            .is_some_and(|value| !value.trim().is_empty())
        || is_played.is_some()
        || is_favorite.is_some()
        || has_overview.is_some()
        || has_subtitles.is_some()
        || is_special_season.is_some()
    {
        return None;
    }

    let mut hasher = sha2::Sha256::new();
    hasher.update(path_item_id.to_le_bytes());
    hash_sorted_library_ids(&mut hasher, &access.visible_library_ids);
    hasher.update([
        u8::from(access.can_download),
        u8::from(access.can_delete),
        u8::from(access.stream_limited),
        u8::from(enable_pinyin_sort),
    ]);
    hash_opt_str(&mut hasher, season_id.as_deref());
    hash_opt_str(&mut hasher, season.as_deref());
    hash_opt_str(&mut hasher, sort_by.as_deref());
    hash_opt_str(&mut hasher, sort_order.as_deref());
    match start_index {
        None => hasher.update([0]),
        Some(idx) => {
            hasher.update([1]);
            hasher.update(idx.to_le_bytes());
        }
    }
    hasher.update(normalize_http_items_limit(*limit).to_le_bytes());
    hash_opt_str(&mut hasher, fields.as_deref());
    hash_opt_bool(&mut hasher, *enable_images);
    hash_opt_str(&mut hasher, enable_image_types.as_deref());
    match image_type_limit {
        None => hasher.update([0]),
        Some(lim) => {
            hasher.update([1]);
            hasher.update(lim.to_le_bytes());
        }
    }
    hash_opt_bool(&mut hasher, *enable_user_data);
    hash_opt_bool(&mut hasher, *enable_total_record_count);

    Some(format!(
        "show-episodes:{user_id}:{path_item_id}:{}",
        hex::encode(hasher.finalize())
    ))
}

pub async fn get_episodes(
    state: Browse,
    auth: AuthenticatedUser,
    id: String,
    q: BrowseQuery,
) -> AppResult<bytes::Bytes> {
    let Some(path_item_id) = parse_media_id(&id) else {
        return Err(requested_show_item_not_found());
    };
    let user_id = user_id_from_query(&auth, q.user_id.as_deref())?;
    let user_cache_epoch = state.media_cache.user_media_read_cache_epoch(user_id);
    let sort_flags = state.search_sort_flags().await;
    let access = UserAccessContext::load(state.catalog_access(), user_id).await?;
    let cache_key = show_episodes_cache_key(
        user_id,
        path_item_id,
        &q,
        sort_flags.enable_pinyin_sort,
        &access,
    );
    let Some(cache_key) = cache_key else {
        let value =
            compute_show_episodes(&state, user_id, path_item_id, &q, &access, sort_flags).await?;
        return super::super::encode(value);
    };
    state
        .media_cache
        .user_media_bytes(
            &cache_key,
            user_cache_epoch,
            SHOW_EPISODES_CACHE_TTL,
            std::future::ready(Ok(())),
            |error| AppError::InternalError(format!("Cannot encode media response: {error}")),
            || compute_show_episodes(&state, user_id, path_item_id, &q, &access, sort_flags),
        )
        .await
}

async fn compute_show_episodes(
    state: &Browse,
    user_id: Uuid,
    path_item_id: i64,
    q: &BrowseQuery,
    access: &UserAccessContext,
    sort_flags: SearchSortFlags,
) -> AppResult<Value> {
    let list_options = q.list_options(ItemProjection::ShowBrowse, false);
    let images = list_options.load_images();
    // Resolve the path and an explicit SeasonId in the same parent batch.
    // A season path may additionally reveal a previously unknown series ID.
    let season = q
        .season_id
        .as_deref()
        .filter(|value| !value.trim().is_empty());
    let explicit_season = season.and_then(parse_media_id);
    let mut ids = vec![path_item_id];
    ids.extend(explicit_season);
    let mut folders =
        crate::browse::parent::visible_tv_folders(state, &ids, access, images).await?;
    let path = folders
        .iter()
        .find(|row| row.id == path_item_id)
        .ok_or_else(requested_show_item_not_found)?;
    let (series_id, path_season) = if path.r#type == "Season" {
        let id = path.series_id.ok_or_else(requested_show_item_not_found)?;
        let season_id = path.id;
        folders.push(visible_show_item(state, id, access, images).await?);
        (id, Some(season_id))
    } else {
        (path.id, None)
    };
    if let Some(parent_id) = q
        .parent_id
        .as_deref()
        .filter(|value| !value.trim().is_empty())
    {
        // The generic BaseItemsRequest parser validates ParentId here, but
        // TvShowsService does not use it to replace the series path scope.
        validate_recommendation_parent_id(parent_id)?;
    }
    let (sort_by, sort_order) = show_sort_options(q);
    let mut query = ItemQuery {
        item_type: Some("Episode".into()),
        sort_by: Some(sort_by),
        sort_order: Some(sort_order),
        enable_chinese_search: sort_flags.enable_chinese_search,
        enable_pinyin_sort: sort_flags.enable_pinyin_sort,
        start_index: q.start_index.unwrap_or(0),
        limit: Some(normalize_http_items_limit(q.limit)),
        skip_total_count: q.enable_total_record_count == Some(false),
        collapse_media_versions: true,
        ..Default::default()
    };
    access.apply_to_item_query(&mut query);
    apply_show_item_filters(q, &mut query, user_id)?;
    // A supplied SeasonId can select a season from another visible show.
    let requested_season_id = if let Some(raw) = season {
        if !is_well_formed_media_id(raw) {
            return Err(AppError::InvalidMediaId);
        }
        let id = explicit_season.ok_or_else(requested_show_item_not_found)?;
        if !folders
            .iter()
            .any(|row| row.id == id && row.r#type == "Season")
        {
            return Err(requested_show_item_not_found());
        }
        Some(id)
    } else {
        path_season
    };
    apply_episode_scope(
        &mut query,
        series_id,
        requested_season_id,
        q.season.as_deref(),
    )?;

    query.fields = list_options.media_fields(Some(&query));
    let (start, adjacent) = episode_window_anchors(q);
    let anchor = start
        .map(EpisodeAnchor::StartItem)
        .or_else(|| adjacent.map(EpisodeAnchor::AdjacentTo));
    let result = match anchor {
        Some(anchor) => query_anchored_episode_page(&state.db, &query, anchor).await?,
        None => query_episode_page(&state.db, &query).await?,
    };
    let items = list_options
        .finalize_rows(state, result.items, user_id, &folders, access, None)
        .await?;
    let total = browse_total_record_count(q, result.total_count as i32);
    Ok(json!({
        "Items": items,
        "TotalRecordCount": total
    }))
}

pub(super) fn apply_episode_scope(
    query: &mut ItemQuery,
    series_id: i64,
    season_id: Option<i64>,
    season: Option<&str>,
) -> AppResult<()> {
    if let Some(season_id) = season_id {
        query.season_id = Some(season_id);
    } else {
        query.series_id = Some(series_id);
        query.parent_index_number = parse_show_season_number(season)?;
    }
    Ok(())
}

async fn require_show_series(
    state: &Browse,
    id: &str,
    access: &UserAccessContext,
    images: bool,
) -> AppResult<std::sync::Arc<emby_db::repo::items::TvFolder>> {
    let id = parse_media_id(id).ok_or_else(requested_show_item_not_found)?;
    let row = visible_show_item(state, id, access, images).await?;
    if row.r#type != "Series" {
        return Err(requested_show_item_not_found());
    }
    Ok(row)
}

async fn visible_show_item(
    state: &Browse,
    id: i64,
    access: &UserAccessContext,
    images: bool,
) -> AppResult<std::sync::Arc<emby_db::repo::items::TvFolder>> {
    crate::browse::parent::visible_tv_folder(state, id, access, images)
        .await?
        .ok_or_else(requested_show_item_not_found)
}

pub(super) fn requested_show_item_not_found() -> AppError {
    AppError::MissingShow
}

pub(super) fn parse_show_season_number(value: Option<&str>) -> AppResult<Option<i32>> {
    let Some(value) = value.map(str::trim).filter(|value| !value.is_empty()) else {
        return Ok(None);
    };
    value.parse::<i32>().map(Some).map_err(|error| {
        let message = match error.kind() {
            std::num::IntErrorKind::PosOverflow | std::num::IntErrorKind::NegOverflow => {
                "Value was either too large or too small for an Int32.".into()
            }
            _ => format!("The input string '{value}' was not in a correct format."),
        };
        AppError::InvalidBrowseFilter(message)
    })
}

pub(super) fn browse_total_record_count(query: &BrowseQuery, total: i32) -> i32 {
    if query.enable_total_record_count == Some(false) {
        0
    } else {
        total
    }
}

pub(super) fn browse_requested_is_played(query: &BrowseQuery) -> Option<bool> {
    played_filter(query.is_played, query.filters.as_deref())
}

pub(super) fn browse_requested_is_favorite(query: &BrowseQuery) -> Option<bool> {
    favorite_filter(query.is_favorite, query.filters.as_deref())
}

fn apply_show_item_filters(
    query: &BrowseQuery,
    item_query: &mut ItemQuery,
    user_id: Uuid,
) -> AppResult<()> {
    item_query.ids = parse_show_item_ids(query.ids.as_deref())?;
    item_query.order_by_ids = true;
    item_query.exclude_ids = parse_show_item_ids(query.exclude_item_ids.as_deref())?;
    let is_played = browse_requested_is_played(query);
    let is_favorite = browse_requested_is_favorite(query);
    item_query.name_contains = query
        .search_term
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned);
    item_query.is_played = is_played;
    item_query.is_favorite = is_favorite;
    item_query.has_overview = query.has_overview;
    item_query.has_subtitles = query.has_subtitles;
    item_query.is_special_season = query.is_special_season;
    if is_played.is_some() || is_favorite.is_some() {
        item_query.user_id = Some(user_id);
    }
    Ok(())
}

pub(super) fn show_sort_options(query: &BrowseQuery) -> (String, String) {
    let fields: Vec<String> = query
        .sort_by
        .as_deref()
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|field| !field.is_empty())
        .map(|field| field.to_ascii_lowercase())
        .collect();
    let sort_by = if fields.iter().any(|field| field == "parentindexnumber") {
        Some("ParentIndexNumber")
    } else if fields.iter().any(|field| field == "indexnumber") {
        Some("IndexNumber")
    } else if fields.iter().any(|field| field == "datecreated") {
        Some("DateCreated")
    } else if fields.iter().any(|field| field == "premieredate") {
        Some("PremiereDate")
    } else if fields.iter().any(|field| field == "productionyear") {
        Some("ProductionYear")
    } else if fields.iter().any(|field| field == "communityrating") {
        Some("CommunityRating")
    } else if fields.iter().any(|field| field == "runtime") {
        Some("Runtime")
    } else {
        None
    };
    match sort_by {
        Some(sort_by) => (
            sort_by.into(),
            query
                .sort_order
                .clone()
                .filter(|order| !order.trim().is_empty())
                .unwrap_or_else(|| "Ascending".into()),
        ),
        // TvShowsService keeps its natural episode order for unsupported sort
        // names (for example SortName); merely sending SortOrder does not
        // reverse that default order.  Across a Series, that natural order
        // must include the season number before the episode number: clients
        // use this full response as their playback queue.
        None => ("ParentIndexNumber".into(), "Ascending".into()),
    }
}

fn parse_show_item_ids(value: Option<&str>) -> AppResult<Option<Vec<i64>>> {
    let mut ids = Vec::new();
    for value in value
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        if !is_well_formed_media_id(value) {
            return Err(AppError::InvalidMediaId);
        }
        // A supplied but unknown numeric ID must never widen the scope.
        ids.push(parse_media_id(value).unwrap_or(NONEXISTENT_MEDIA_ID));
    }
    Ok((!ids.is_empty()).then_some(ids))
}

fn has_nonempty_csv_value(value: Option<&str>) -> bool {
    value
        .unwrap_or_default()
        .split(',')
        .any(|value| !value.trim().is_empty())
}
