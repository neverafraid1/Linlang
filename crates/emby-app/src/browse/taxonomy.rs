//! GenresService + PersonsService + StudiosService + OfficialRatingService route handlers.

use crate::error::{AppError, AppResult};
use emby_db::repo::items::{SortDirection, SortSpec};
use emby_db::repo::people::PersonRow;
use emby_db::repo::taxonomy::{GenreRow, TaxonomyKind, VisibleTaxonomyValue};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::time::Duration;

use crate::authentication::AuthenticatedUser;
use crate::browse::Browse;
use crate::browse::access::parse_emby_query_user_id;
use crate::browse::params::{catalog_cache_key_fragment, empty_items_value, favorite_filter};
use crate::resource_ids::parse_optional_parent_id;
use emby_catalog::taxonomy::{
    genre_base_item, genre_detail_item, genre_primary_tags, taxonomy_detail_item, taxonomy_id,
};
use emby_catalog::{
    people::{person_record_from_stored, person_record_to_dto},
    projection::{ItemProjection, project_item_dto},
    user_data::{attach_user_data, default_user_data_json, default_user_data_with_favorite},
};
use uuid::Uuid;

const PERSON_TAXONOMY_CACHE_TTL: Duration = Duration::from_secs(300);

fn optional_bool_ci<'de, D>(deserializer: D) -> Result<Option<bool>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let raw = Option::<String>::deserialize(deserializer)?;
    let Some(value) = raw
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return Ok(None);
    };
    if value.eq_ignore_ascii_case("true") {
        Ok(Some(true))
    } else if value.eq_ignore_ascii_case("false") {
        Ok(Some(false))
    } else {
        Err(serde::de::Error::custom(format!(
            "String '{value}' was not recognized as a valid Boolean."
        )))
    }
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub struct TaxonomyQuery {
    #[serde(alias = "userId", alias = "userid", alias = "UserID")]
    user_id: Option<String>,
    #[serde(alias = "parentId", alias = "parentid", alias = "ParentID")]
    parent_id: Option<String>,
    #[serde(alias = "recursive")]
    recursive: Option<bool>,
    #[serde(alias = "startIndex", alias = "startindex")]
    #[serde(deserialize_with = "emby_dto::paging::empty_i64_as_none")]
    start_index: Option<i64>,
    #[serde(alias = "limit")]
    #[serde(deserialize_with = "emby_dto::paging::empty_i64_as_none")]
    limit: Option<i64>,
    #[serde(alias = "fields")]
    fields: Option<String>,
    #[serde(alias = "includeItemTypes", alias = "includeitemtypes")]
    include_item_types: Option<String>,
    #[serde(alias = "searchTerm", alias = "searchterm")]
    search_term: Option<String>,
    #[serde(alias = "filters")]
    filters: Option<String>,
    #[serde(alias = "isFavorite", alias = "isfavorite")]
    is_favorite: Option<bool>,
    #[serde(alias = "sortBy", alias = "sortby")]
    sort_by: Option<String>,
    #[serde(alias = "sortOrder", alias = "sortorder")]
    sort_order: Option<String>,
    #[serde(
        alias = "enableTotalRecordCount",
        alias = "enabletotalrecordcount",
        deserialize_with = "optional_bool_ci"
    )]
    enable_total_record_count: Option<bool>,
}

fn taxonomy_item(kind: &str, name: &str, server_id: &str, include_user_data: bool) -> Value {
    let mut item = json!({
        "Name": name,
        "Id": taxonomy_id(kind, name),
        "ServerId": server_id,
        "Type": kind,
        "ImageTags": {},
        "BackdropImageTags": [],
    });
    if include_user_data {
        item["UserData"] = default_user_data_json();
    }
    item
}

struct PagedTaxonomyValues {
    items: Vec<String>,
    total: usize,
}

struct ResolvedTaxonomyScope {
    access: emby_catalog::access::UserAccessContext,
    parent_id: Option<i64>,
    include_types: Option<Vec<String>>,
    scoped_entity_ids: Option<Vec<i64>>,
    force_empty: bool,
}

async fn resolve_taxonomy_scope(
    state: &Browse,
    access: emby_catalog::access::UserAccessContext,
    viewer_user_id: Uuid,
    parent_id: Option<i64>,
    include_types: Option<Vec<String>>,
) -> AppResult<ResolvedTaxonomyScope> {
    use emby_catalog::virtual_libraries::ResolvedScope;
    match emby_catalog::virtual_libraries::resolve_virtual_library_matched_scope(
        &state.db,
        parent_id,
        &access,
        viewer_user_id,
        include_types.clone(),
    )
    .await?
    {
        ResolvedScope::Empty => Ok(ResolvedTaxonomyScope {
            access,
            parent_id: None,
            include_types: None,
            scoped_entity_ids: Some(Vec::new()),
            force_empty: true,
        }),
        ResolvedScope::Matched(scope) => {
            let mut access = access;
            access.visible_library_ids = scope.effective_library_ids;
            Ok(ResolvedTaxonomyScope {
                access,
                parent_id: None,
                include_types: Some(scope.allowed_lowercase_types),
                scoped_entity_ids: Some(scope.matched_entity_ids),
                force_empty: false,
            })
        }
        ResolvedScope::Physical => Ok(ResolvedTaxonomyScope {
            access,
            parent_id,
            include_types,
            scoped_entity_ids: None,
            force_empty: false,
        }),
    }
}

/// Return the small, de-duplicated taxonomy set directly from PostgreSQL.
/// The previous path transferred every media row and its JSON arrays to Rust
/// before de-duplicating, which does not scale with a large library.
async fn taxonomy_values_for_query(
    state: &Browse,
    q: &TaxonomyQuery,
    auth: &AuthenticatedUser,
    kind: TaxonomyKind,
) -> AppResult<Vec<String>> {
    let cache_kind = match kind {
        TaxonomyKind::Genres => "genres",
        TaxonomyKind::Studios => "studios",
        TaxonomyKind::People => "people",
    };
    let include_types = q.include_item_types.as_deref().map(parse_csv_lowercase);
    let parent_id = parse_optional_parent_id(q.parent_id.as_deref())?;
    let policy_user_id = taxonomy_user_id(auth, q.user_id.as_deref())?;
    let access =
        emby_catalog::access::UserAccessContext::load(state.catalog_access(), policy_user_id)
            .await?;
    let resolved =
        resolve_taxonomy_scope(state, access, policy_user_id, parent_id, include_types).await?;
    if resolved.force_empty {
        return Ok(Vec::new());
    }
    let recursive = q.recursive.unwrap_or(true);
    if !state.media_cache.has_store() || resolved.scoped_entity_ids.is_some() {
        return emby_db::repo::taxonomy::list_values_scoped(
            &state.db,
            kind,
            &video_item_types(),
            &resolved.access.visible_library_ids,
            resolved.include_types.as_deref(),
            resolved.parent_id,
            recursive,
            resolved.access.parental_rating_limit,
            resolved.access.policy_tags(),
            resolved.access.policy_inclusive(),
            resolved.scoped_entity_ids.as_deref(),
        )
        .await
        .map_err(Into::into);
    }
    let scope = catalog_cache_key_fragment(
        &resolved.access,
        resolved.parent_id,
        recursive,
        resolved.include_types.as_deref(),
    );
    // Genre and studio aggregation expands every matching JSONB metadata
    // array. The resulting set is small, but the query is O(catalogue size),
    // so cache the complete scoped value set before API paging/search is
    // applied. This mirrors the existing cached People taxonomy path.
    let cache_key = || format!("taxonomy-values:{cache_kind}:{scope}");
    let value = state
        .media_cache
        .get_or_compute_media_read_json::<_, _, AppError>(
            cache_key,
            Duration::from_secs(30),
            || async {
                let values = emby_db::repo::taxonomy::list_values(
                    &state.db,
                    kind,
                    &video_item_types(),
                    &resolved.access.visible_library_ids,
                    resolved.include_types.as_deref(),
                    resolved.parent_id,
                    recursive,
                    resolved.access.parental_rating_limit,
                    resolved.access.policy_tags(),
                    resolved.access.policy_inclusive(),
                )
                .await?;
                Ok(json!({ "Items": values }))
            },
        )
        .await?;
    Ok(value
        .get("Items")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default())
}

fn taxonomy_user_id(auth: &AuthenticatedUser, requested: Option<&str>) -> AppResult<Uuid> {
    let policy_user_id = parse_emby_query_user_id(requested)?.unwrap_or(auth.user_id);
    if !auth.is_admin && policy_user_id != auth.user_id {
        return Err(crate::error::AppError::Forbidden(
            "Cannot access another user's taxonomy".into(),
        ));
    }
    Ok(policy_user_id)
}

fn has_explicit_query_user_id(query: &TaxonomyQuery) -> bool {
    query
        .user_id
        .as_deref()
        .is_some_and(|value| !value.is_empty())
}

fn taxonomy_result(
    values: Vec<String>,
    q: &TaxonomyQuery,
    kind: &str,
    server_id: &str,
    enable_chinese_search: bool,
) -> Value {
    let page = paged_taxonomy_values(values, q, enable_chinese_search);
    let items: Vec<Value> = page
        .items
        .iter()
        .map(|name| taxonomy_item(kind, name, server_id, has_explicit_query_user_id(q)))
        .collect();
    let total = if q.enable_total_record_count == Some(false) {
        0
    } else {
        page.total
    };
    json!({
        "Items": items,
        "TotalRecordCount": total,
    })
}

async fn genre_taxonomy_result(
    state: &Browse,
    values: Vec<String>,
    q: &TaxonomyQuery,
) -> AppResult<Value> {
    let enable_chinese_search = state.search_sort_flags().await.enable_chinese_search;
    let page = paged_taxonomy_values(values, q, enable_chinese_search);
    let records = ensure_genre_rows(state, &page.items).await?;
    // Generating a composite poster requires scanning candidate artwork and
    // decoding image files.  Do it only when that genre is opened/requested,
    // never in the latency-sensitive taxonomy listing.
    let primary_tags =
        genre_primary_tags(&state.db, records.iter().map(|record| record.id)).await?;
    let items = records
        .into_iter()
        .map(|record| {
            let mut item = genre_base_item(&state.server_id, &record, &primary_tags);
            if has_explicit_query_user_id(q) {
                item["UserData"] = default_user_data_json();
            }
            item
        })
        .collect::<Vec<_>>();
    let total = if q.enable_total_record_count == Some(false) {
        0
    } else {
        page.total
    };
    Ok(json!({
        "Items": items,
        "TotalRecordCount": total,
    }))
}

async fn ensure_genre_rows(state: &Browse, names: &[String]) -> AppResult<Vec<GenreRow>> {
    emby_db::repo::taxonomy::ensure_genre_rows(&state.db, names)
        .await
        .map_err(Into::into)
}

async fn ensure_visible_genre(
    state: &Browse,
    auth: &AuthenticatedUser,
    requested_name: &str,
    q: &TaxonomyQuery,
) -> AppResult<GenreRow> {
    let name = taxonomy_values_for_query(state, q, auth, TaxonomyKind::Genres)
        .await?
        .into_iter()
        .find(|name| name.eq_ignore_ascii_case(requested_name))
        .ok_or(AppError::MissingObject)?;
    ensure_genre_rows(state, &[name])
        .await?
        .into_iter()
        .next()
        .ok_or_else(|| AppError::InternalError("Genre record was not created".into()))
}

async fn visible_taxonomy_value(
    state: &Browse,
    viewer_user_id: Uuid,
    requested_name: &str,
    kind: TaxonomyKind,
    q: &TaxonomyQuery,
) -> AppResult<VisibleTaxonomyValue> {
    let include_types = q.include_item_types.as_deref().map(parse_csv_lowercase);
    let parent_id = parse_optional_parent_id(q.parent_id.as_deref())?;
    let access =
        emby_catalog::access::UserAccessContext::load(state.catalog_access(), viewer_user_id)
            .await?;
    let resolved =
        resolve_taxonomy_scope(state, access, viewer_user_id, parent_id, include_types).await?;
    if resolved.force_empty {
        return Err(AppError::MissingObject);
    }
    let found = emby_db::repo::taxonomy::find_visible_value_scoped(
        &state.db,
        kind,
        &resolved.access.visible_library_ids,
        &video_item_types(),
        resolved.include_types.as_deref(),
        resolved.parent_id,
        q.recursive.unwrap_or(true),
        requested_name,
        resolved.access.parental_rating_limit,
        resolved.access.policy_tags(),
        resolved.access.policy_inclusive(),
        resolved.scoped_entity_ids.as_deref(),
    )
    .await?
    .ok_or(AppError::MissingObject)?;
    Ok(found)
}

fn paged_taxonomy_values(
    values: Vec<String>,
    q: &TaxonomyQuery,
    enable_chinese_search: bool,
) -> PagedTaxonomyValues {
    let search = q
        .search_term
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let mut unique = BTreeMap::<String, String>::new();
    for value in values {
        let value = value.trim();
        if value.is_empty() {
            continue;
        }
        if search.is_some_and(|term| {
            if enable_chinese_search {
                !emby_core::chinese::matches_chinese_search(&[Some(value)], term)
            } else {
                !value.to_lowercase().contains(&term.to_lowercase())
            }
        }) {
            continue;
        }
        unique
            .entry(value.to_ascii_lowercase())
            .or_insert_with(|| value.to_string());
    }
    let mut all_values: Vec<String> = unique.into_values().collect();
    if SortDirection::parse_first(q.sort_order.as_deref()).is_descending() {
        all_values.reverse();
    }
    let total = all_values.len();
    let start = q.start_index.unwrap_or(0).max(0) as usize;
    let limit = q
        .limit
        .unwrap_or_else(|| all_values.len().saturating_sub(start) as i64)
        .max(0) as usize;
    PagedTaxonomyValues {
        items: all_values.into_iter().skip(start).take(limit).collect(),
        total,
    }
}

async fn cached_fast_person_taxonomy_rows_page(
    state: &Browse,
    scope: impl FnOnce() -> String + Send + Sync,
    visible_library_ids: &[i64],
    descending: bool,
    start: i64,
    limit: i64,
    include_total: bool,
) -> AppResult<(Vec<PersonRow>, i64)> {
    let scope = std::sync::LazyLock::new(scope);
    let page_fut = async {
        let page_cache_key = || {
            format!(
                "person-taxonomy-rows-page:{}:desc={descending}:start={start}:limit={limit}",
                scope.as_str()
            )
        };
        let page_value = state
            .media_cache
            .get_or_compute_media_read_json::<_, _, AppError>(
                page_cache_key,
                PERSON_TAXONOMY_CACHE_TTL,
                || async {
                    let rows = emby_db::repo::taxonomy::list_person_rows_page_fast(
                        &state.db,
                        visible_library_ids,
                        descending,
                        start,
                        limit,
                    )
                    .await?;
                    Ok(json!({ "Items": rows }))
                },
            )
            .await?;
        #[derive(Deserialize)]
        struct Page {
            #[serde(rename = "Items")]
            items: Vec<PersonRow>,
        }
        serde_json::from_value::<Page>(page_value)
            .map(|page| page.items)
            .map_err(|err| AppError::InternalError(format!("Invalid cached person page: {err}")))
    };
    let total_fut = async {
        let total_cache_key = || format!("person-taxonomy-total:{}", scope.as_str());
        let total_value = state
            .media_cache
            .get_or_compute_media_read_json::<_, _, AppError>(
                total_cache_key,
                PERSON_TAXONOMY_CACHE_TTL,
                || async {
                    let total = emby_db::repo::taxonomy::count_person_taxonomy_fast(
                        &state.db,
                        visible_library_ids,
                    )
                    .await?;
                    Ok(json!({ "TotalRecordCount": total }))
                },
            )
            .await?;
        total_value
            .get("TotalRecordCount")
            .and_then(Value::as_i64)
            .ok_or_else(|| AppError::InternalError("Invalid cached person count".into()))
    };

    if !include_total {
        let rows = page_fut.await?;
        return Ok((rows, 0));
    }
    if start > 0 || limit <= 500 {
        return tokio::try_join!(page_fut, total_fut);
    }

    let rows = page_fut.await?;
    let total = if (rows.len() as i64) < limit {
        // Exhaustive first page on unbounded/wide limit: no additional visible
        // people can exist beyond what was just returned.
        rows.len() as i64
    } else {
        total_fut.await?
    };
    Ok((rows, total))
}

/// Page the high-cardinality People taxonomy in PostgreSQL. Other taxonomy
/// kinds are intentionally kept on the small shared helper above, while an
/// actor list can contain tens of thousands of names even when a client asks
/// for a single page.
async fn person_taxonomy_page_for_query(
    state: &Browse,
    q: &TaxonomyQuery,
    user_id: Uuid,
    favorite: Option<bool>,
) -> AppResult<(Vec<PersonRow>, i64)> {
    let include_types = q.include_item_types.as_deref().map(parse_csv_lowercase);
    let parent_id = parse_optional_parent_id(q.parent_id.as_deref())?;
    let access =
        emby_catalog::access::UserAccessContext::load(state.catalog_access(), user_id).await?;
    let resolved = resolve_taxonomy_scope(state, access, user_id, parent_id, include_types).await?;
    if resolved.force_empty {
        return Ok((Vec::new(), 0));
    }
    let recursive = q.recursive.unwrap_or(true);
    let search = q
        .search_term
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let enable_chinese_search = state.search_sort_flags().await.enable_chinese_search;
    let start = q.start_index.unwrap_or(0).max(0);
    let limit = q.limit.unwrap_or(i64::MAX).max(0);
    let include_total = q.enable_total_record_count != Some(false);
    if let Some(is_favorite) = favorite {
        // Favorites are identity-based and user-specific. Never cache them
        // as a shared, name-deduplicated taxonomy page.
        let sort = SortSpec::parse(q.sort_by.as_deref(), q.sort_order.as_deref());
        let filter = emby_db::repo::people::PeopleFavoriteFilter {
            user_id,
            is_favorite,
            include_item_types: resolved.include_types.as_deref(),
            parent_id: resolved.parent_id,
            recursive,
            entity_ids: resolved.scoped_entity_ids.as_deref(),
        };
        return Ok(emby_db::repo::people::people_page(
            &state.db,
            &resolved.access.visible_library_ids,
            resolved.access.visibility_policy(),
            Some(&filter),
            search,
            enable_chinese_search,
            sort.is_primary_date_created(),
            sort.primary_direction.is_descending(),
            false,
            start,
            limit,
            include_total,
        )
        .await?);
    }
    let descending = SortDirection::parse_first(q.sort_order.as_deref()).is_descending();
    let video_types = video_item_types();
    let scope = || {
        catalog_cache_key_fragment(
            &resolved.access,
            resolved.parent_id,
            resolved.parent_id.is_none() || recursive,
            resolved.include_types.as_deref(),
        )
    };
    if emby_db::repo::taxonomy::can_use_fast_person_taxonomy(
        &video_types,
        resolved.include_types.as_deref(),
        resolved.parent_id,
        resolved.access.parental_rating_limit,
        resolved.access.policy_tags(),
        resolved.scoped_entity_ids.as_deref(),
        search,
    ) {
        return cached_fast_person_taxonomy_rows_page(
            state,
            scope,
            &resolved.access.visible_library_ids,
            descending,
            start,
            limit,
            include_total,
        )
        .await;
    }
    let fetch_page = || async {
        let page = emby_db::repo::taxonomy::list_person_page_scoped(
            &state.db,
            &video_types,
            &resolved.access.visible_library_ids,
            resolved.include_types.as_deref(),
            resolved.parent_id,
            recursive,
            resolved.access.parental_rating_limit,
            resolved.access.policy_tags(),
            resolved.access.policy_inclusive(),
            resolved.scoped_entity_ids.as_deref(),
            search,
            enable_chinese_search,
            descending,
            start,
            limit,
        )
        .await?;
        Ok::<_, AppError>((page.items, page.total_count))
    };
    let (rows, total) = if !state.media_cache.has_store() || resolved.scoped_entity_ids.is_some() {
        fetch_page().await?
    } else {
        // Cache the selected profiles, never a list of names to resolve again.
        let key = || {
            format!(
                "person-taxonomy-profiles:{}:search={}:zh={enable_chinese_search}:desc={descending}:start={start}:limit={limit}",
                scope(),
                search.unwrap_or_default(),
            )
        };
        let value = state
            .media_cache
            .get_or_compute_media_read_json::<_, _, AppError>(
                key,
                PERSON_TAXONOMY_CACHE_TTL,
                || async {
                    let page = fetch_page().await?;
                    Ok(json!(page))
                },
            )
            .await?;
        serde_json::from_value(value)
            .map_err(|err| AppError::InternalError(format!("Invalid cached person page: {err}")))?
    };
    Ok((rows, if include_total { total } else { 0 }))
}

fn video_item_types() -> Vec<&'static str> {
    vec!["Movie", "Series", "Season", "Episode", "Video", "Trailer"]
}

fn parse_csv_lowercase(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_ascii_lowercase)
        .collect()
}

pub async fn list_genres(
    state: Browse,
    auth: AuthenticatedUser,
    q: TaxonomyQuery,
) -> AppResult<Value> {
    if taxonomy_requested_is_favorite(&q) == Some(true) {
        let _ = taxonomy_user_id(&auth, q.user_id.as_deref())?;
        return Ok(empty_items_value());
    }
    let values = taxonomy_values_for_query(&state, &q, &auth, TaxonomyKind::Genres).await?;
    genre_taxonomy_result(&state, values, &q).await
}

pub async fn get_genre(
    state: Browse,
    auth: AuthenticatedUser,
    name: String,
    q: TaxonomyQuery,
) -> AppResult<Value> {
    let row = ensure_visible_genre(&state, &auth, &name, &q).await?;
    Ok(genre_detail_item(
        &state.db,
        &state.server_id,
        row,
        has_explicit_query_user_id(&q),
    )
    .await?)
}

pub async fn list_persons(
    state: Browse,
    auth: AuthenticatedUser,
    q: TaxonomyQuery,
) -> AppResult<Value> {
    let user_id = taxonomy_user_id(&auth, q.user_id.as_deref())?;
    let favorite = taxonomy_requested_is_favorite(&q);
    let (rows, total) = person_taxonomy_page_for_query(&state, &q, user_id, favorite).await?;
    let include_user_data = has_explicit_query_user_id(&q);
    let favorite_person_ids = if include_user_data && favorite.is_none() && !rows.is_empty() {
        let person_ids: Vec<i64> = rows.iter().map(|person| person.id).collect();
        emby_db::repo::people::favorite_ids(&state.db, user_id, &person_ids).await?
    } else {
        Default::default()
    };
    let server_id = Some(state.server_id.as_str());
    let mut items = Vec::with_capacity(rows.len());
    for row in rows {
        let person_id = row.id;
        let dto = person_record_to_dto(person_record_from_stored(row), server_id);
        let mut item = project_item_dto(dto, ItemProjection::Person, q.fields.as_deref(), None);
        if include_user_data {
            item["UserData"] = default_user_data_with_favorite(
                favorite.unwrap_or_else(|| favorite_person_ids.contains(&person_id)),
            );
        }
        items.push(item);
    }
    Ok(json!({
        "Items": items,
        "TotalRecordCount": total
    }))
}

fn taxonomy_requested_is_favorite(q: &TaxonomyQuery) -> Option<bool> {
    favorite_filter(q.is_favorite, q.filters.as_deref())
}

pub async fn get_person(
    state: Browse,
    auth: AuthenticatedUser,
    name: String,
    q: TaxonomyQuery,
) -> AppResult<Value> {
    let user_id = taxonomy_user_id(&auth, q.user_id.as_deref())?;
    let found = visible_taxonomy_value(&state, user_id, &name, TaxonomyKind::People, &q).await?;
    let stored = found
        .person
        .ok_or_else(|| AppError::InternalError("Missing scoped person profile".into()))?;
    let mut person =
        person_record_to_dto(person_record_from_stored(stored), Some(&state.server_id));
    if has_explicit_query_user_id(&q) {
        attach_user_data(state.catalog_access(), &mut person, user_id).await?;
    }
    let item = serde_json::to_value(person).map_err(|error| {
        AppError::InternalError(format!("Cannot serialize person detail: {error}"))
    })?;
    Ok(taxonomy_detail_item(
        item,
        "Person",
        &found.name,
        &state.server_id,
        found.date_created,
        found.date_created,
        has_explicit_query_user_id(&q),
    ))
}

pub async fn list_studios(
    state: Browse,
    auth: AuthenticatedUser,
    q: TaxonomyQuery,
) -> AppResult<Value> {
    if taxonomy_requested_is_favorite(&q) == Some(true) {
        let _ = taxonomy_user_id(&auth, q.user_id.as_deref())?;
        return Ok(empty_items_value());
    }
    let values = taxonomy_values_for_query(&state, &q, &auth, TaxonomyKind::Studios).await?;
    let enable_chinese_search = state.search_sort_flags().await.enable_chinese_search;
    Ok(taxonomy_result(
        values,
        &q,
        "Studio",
        &state.server_id,
        enable_chinese_search,
    ))
}

pub async fn get_studio(
    state: Browse,
    auth: AuthenticatedUser,
    name: String,
    q: TaxonomyQuery,
) -> AppResult<Value> {
    let user_id = taxonomy_user_id(&auth, q.user_id.as_deref())?;
    let found = visible_taxonomy_value(&state, user_id, &name, TaxonomyKind::Studios, &q).await?;
    Ok(taxonomy_detail_item(
        taxonomy_item("Studio", &found.name, &state.server_id, false),
        "Studio",
        &found.name,
        &state.server_id,
        found.date_created,
        found.date_created,
        has_explicit_query_user_id(&q),
    ))
}

pub async fn list_official_ratings(
    state: Browse,
    auth: AuthenticatedUser,
    q: TaxonomyQuery,
) -> AppResult<Value> {
    let policy_user_id = taxonomy_user_id(&auth, q.user_id.as_deref())?;
    if taxonomy_requested_is_favorite(&q) == Some(true) {
        return Ok(empty_items_value());
    }
    let access =
        emby_catalog::access::UserAccessContext::load(state.catalog_access(), policy_user_id)
            .await?;
    let include_types = q.include_item_types.as_deref().map(parse_csv_lowercase);
    let parent_id = parse_optional_parent_id(q.parent_id.as_deref())?;
    let resolved =
        resolve_taxonomy_scope(&state, access, policy_user_id, parent_id, include_types).await?;
    if resolved.force_empty {
        return Ok(empty_items_value());
    }
    let rows = emby_db::repo::taxonomy::list_official_ratings_scoped(
        &state.db,
        &resolved.access.visible_library_ids,
        resolved.include_types.as_deref(),
        resolved.parent_id,
        q.recursive.unwrap_or(true),
        resolved.access.parental_rating_limit,
        resolved.access.policy_tags(),
        resolved.access.policy_inclusive(),
        resolved.scoped_entity_ids.as_deref(),
    )
    .await?;
    let enable_chinese_search = state.search_sort_flags().await.enable_chinese_search;
    let page = paged_taxonomy_values(rows, &q, enable_chinese_search);
    let ratings: Vec<Value> = page.items.iter().map(|r| json!({ "Name": r })).collect();
    let total = if q.enable_total_record_count == Some(false) {
        0
    } else {
        page.total
    };
    Ok(json!({
        "Items": ratings,
        "TotalRecordCount": total
    }))
}

pub async fn visible_genre_id(
    state: &Browse,
    auth: &AuthenticatedUser,
    name: &str,
) -> AppResult<i64> {
    Ok(
        ensure_visible_genre(state, auth, name, &TaxonomyQuery::default())
            .await?
            .id,
    )
}

pub use emby_db::repo::taxonomy::DictionaryKind;
#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub struct TagQuery {
    #[serde(alias = "userId", alias = "userid", alias = "UserID")]
    user_id: Option<String>,
    #[serde(alias = "parentId", alias = "parentid", alias = "ParentID")]
    parent_id: Option<String>,
    #[serde(alias = "includeItemTypes", alias = "includeitemtypes")]
    include_item_types: Option<String>,
    #[serde(alias = "recursive")]
    recursive: Option<bool>,
    #[serde(alias = "startIndex", alias = "startindex")]
    #[serde(deserialize_with = "emby_dto::paging::empty_i64_as_none")]
    start_index: Option<i64>,
    #[serde(alias = "limit")]
    #[serde(deserialize_with = "emby_dto::paging::empty_i64_as_none")]
    limit: Option<i64>,
    #[serde(alias = "sortBy", alias = "sortby")]
    sort_by: Option<String>,
    #[serde(alias = "sortOrder", alias = "sortorder")]
    sort_order: Option<String>,
}

pub async fn list_tag_dictionary(
    state: Browse,
    auth: AuthenticatedUser,
    q: TagQuery,
    kind: DictionaryKind,
) -> AppResult<Value> {
    let pool = &state.db;
    let user_id = requested_user_id(&auth, q.user_id.as_deref())?;
    let access =
        emby_catalog::access::UserAccessContext::load(state.catalog_access(), user_id).await?;
    let include_types = q.include_item_types.as_deref().map(parse_csv_lowercase);
    let parent_id = parse_optional_parent_id(q.parent_id.as_deref())?;
    let recursive = q.recursive.unwrap_or(true);
    use emby_catalog::virtual_libraries::ResolvedScope;
    let values = match emby_catalog::virtual_libraries::resolve_virtual_library_matched_scope(
        pool,
        parent_id,
        &access,
        user_id,
        include_types.clone(),
    )
    .await?
    {
        ResolvedScope::Empty => Vec::new(),
        ResolvedScope::Matched(vscope) => {
            emby_db::repo::taxonomy::list_dictionary_values_scoped(
                pool,
                kind,
                &video_item_types(),
                &vscope.effective_library_ids,
                Some(&vscope.allowed_lowercase_types),
                None,
                recursive,
                access.parental_rating_limit,
                access.policy_tags(),
                access.policy_inclusive(),
                Some(&vscope.matched_entity_ids),
            )
            .await?
        }
        ResolvedScope::Physical => {
            emby_db::repo::taxonomy::list_dictionary_values(
                pool,
                kind,
                &video_item_types(),
                &access.visible_library_ids,
                include_types.as_deref(),
                parent_id,
                recursive,
                access.parental_rating_limit,
                access.policy_tags(),
                access.policy_inclusive(),
            )
            .await?
        }
    };

    Ok(tag_result(values, &q, &kind))
}

fn tag_result(values: Vec<String>, q: &TagQuery, kind: &DictionaryKind) -> Value {
    let mut unique = BTreeMap::<String, String>::new();
    for value in values {
        let value = value.trim();
        if value.is_empty() {
            continue;
        }
        unique
            .entry(value.to_ascii_lowercase())
            .or_insert_with(|| value.to_string());
    }
    let mut all_values: Vec<String> = unique.into_values().collect();
    if matches!(kind, DictionaryKind::Years) {
        all_values.sort_by(
            |left, right| match (left.parse::<i32>(), right.parse::<i32>()) {
                (Ok(a), Ok(b)) => a.cmp(&b),
                _ => left.cmp(right),
            },
        );
    }
    let _ = &q.sort_by;
    if SortDirection::parse_first(q.sort_order.as_deref()).is_descending() {
        all_values.reverse();
    }
    let total = all_values.len();
    let start = q.start_index.unwrap_or(0).max(0) as usize;
    let limit = q
        .limit
        .unwrap_or_else(|| all_values.len().saturating_sub(start) as i64)
        .max(0) as usize;
    let items: Vec<Value> = all_values
        .iter()
        .skip(start)
        .take(limit)
        .map(|value| {
            if matches!(kind, DictionaryKind::Years) {
                json!({ "Name": value })
            } else {
                json!({
                    "Name": value,
                    "Id": value,
                })
            }
        })
        .collect();
    json!({
        "Items": items,
        "TotalRecordCount": total,
    })
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub struct TrailersQuery {
    user_id: Option<String>,
    #[serde(deserialize_with = "emby_dto::paging::empty_i64_as_none")]
    start_index: Option<i64>,
    #[serde(deserialize_with = "emby_dto::paging::empty_i64_as_none")]
    limit: Option<i64>,
}

pub async fn find_trailers(
    state: Browse,
    auth: AuthenticatedUser,
    q: TrailersQuery,
) -> AppResult<emby_dto::query::QueryResult<emby_dto::base_item::BaseItemDto>> {
    use emby_catalog::item_dto::row_to_dto_with_server_id;
    use emby_db::repo::items::ItemQuery;
    use emby_dto::base_item::BaseItemDto;
    use emby_dto::query::QueryResult;

    let user_id = requested_user_id(&auth, q.user_id.as_deref())?;
    let access =
        emby_catalog::access::UserAccessContext::load(state.catalog_access(), user_id).await?;
    let mut query = ItemQuery {
        item_type: Some("Trailer".into()),
        start_index: q.start_index.unwrap_or(0),
        limit: q.limit,
        ..Default::default()
    };
    access.apply_to_item_query(&mut query);
    let result = emby_db::repo::items::query_items(&state.db, &query).await?;
    let items: Vec<BaseItemDto> = result
        .items
        .into_iter()
        .map(|row| row_to_dto_with_server_id(row, Some(state.server_id.as_str())))
        .collect();
    let total = result.total_count as i32;
    Ok(QueryResult {
        items,
        total_record_count: total,
        start_index: query.start_index as i32,
    })
}

fn requested_user_id(auth: &AuthenticatedUser, requested: Option<&str>) -> AppResult<Uuid> {
    let requested = requested
        .map(|value| {
            Uuid::parse_str(value).map_err(|_| AppError::ValidationError("Invalid user ID".into()))
        })
        .transpose()?
        .unwrap_or(auth.user_id);
    if !auth.is_admin && requested != auth.user_id {
        return Err(AppError::Forbidden(
            "Cannot access another user's media".into(),
        ));
    }
    Ok(requested)
}

#[cfg(test)]
mod tests {
    use super::{
        TaxonomyQuery, default_user_data_json, taxonomy_detail_item, taxonomy_requested_is_favorite,
    };
    use chrono::TimeZone;
    use serde_json::json;

    #[test]
    fn persons_favorite_filter_matches_emby_spelling() {
        assert_eq!(
            taxonomy_requested_is_favorite(&TaxonomyQuery {
                filters: Some("IsFavorite".into()),
                ..Default::default()
            }),
            Some(true)
        );
        assert_eq!(
            taxonomy_requested_is_favorite(&TaxonomyQuery {
                filters: Some("IsPlayed,IsFavorite".into()),
                ..Default::default()
            }),
            Some(true)
        );
        assert_eq!(
            taxonomy_requested_is_favorite(&TaxonomyQuery::default()),
            None
        );
    }

    #[test]
    fn taxonomy_detail_uses_emby_entity_fields_without_media_fields() {
        let timestamp = chrono::Utc.with_ymd_and_hms(2026, 7, 29, 12, 0, 0).unwrap();
        let detail = taxonomy_detail_item(
            json!({
                "Id": "person-id",
                "ImageTags": { "Primary": "image-tag" },
                "MediaStreams": [],
                "Path": "/private/media.mkv",
                "UserData": { "Played": false },
                "ProductionYear": 1984,
            }),
            "Person",
            "Example Person",
            "server-id",
            timestamp,
            timestamp,
            false,
        );

        assert_eq!(detail["Type"], "Person");
        assert_eq!(detail["CanDelete"], false);
        assert_eq!(detail["CanDownload"], false);
        assert_eq!(detail["ProviderIds"], json!({}));
        assert_eq!(detail["ProductionYear"], 1984);
        assert!(detail.get("DateCreated").is_some());
        assert!(detail.get("DateModified").is_some());
        assert!(detail.get("MediaStreams").is_none());
        assert!(detail.get("Path").is_none());
        assert!(detail.get("UserData").is_none());
    }

    #[test]
    fn taxonomy_detail_adds_emby_user_fields_only_for_explicit_user_queries() {
        let timestamp = chrono::Utc.with_ymd_and_hms(2026, 7, 29, 12, 0, 0).unwrap();
        let detail = taxonomy_detail_item(
            json!({}),
            "Genre",
            "Example Genre",
            "server-id",
            timestamp,
            timestamp,
            true,
        );

        assert!(detail.get("SupportsSync").is_none());
        assert_eq!(detail["UserData"], default_user_data_json());
    }

    #[test]
    fn taxonomy_query_parses_enable_total_record_count_case_insensitively() {
        let omitted = serde_urlencoded::from_str::<TaxonomyQuery>("");
        assert_eq!(omitted.ok().and_then(|q| q.enable_total_record_count), None);

        let lower_false =
            serde_urlencoded::from_str::<TaxonomyQuery>("EnableTotalRecordCount=false");
        assert_eq!(
            lower_false.ok().and_then(|q| q.enable_total_record_count),
            Some(false)
        );

        let mixed_false =
            serde_urlencoded::from_str::<TaxonomyQuery>("enableTotalRecordCount=False");
        assert_eq!(
            mixed_false.ok().and_then(|q| q.enable_total_record_count),
            Some(false)
        );

        let upper_true = serde_urlencoded::from_str::<TaxonomyQuery>("enabletotalrecordcount=TRUE");
        assert_eq!(
            upper_true.ok().and_then(|q| q.enable_total_record_count),
            Some(true)
        );

        let invalid = serde_urlencoded::from_str::<TaxonomyQuery>("EnableTotalRecordCount=maybe");
        assert!(invalid.is_err());
    }
}
