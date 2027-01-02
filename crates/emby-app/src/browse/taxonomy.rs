//! GenresService + PersonsService + StudiosService + OfficialRatingService route handlers.

use crate::error::{AppError, AppResult};
use emby_db::repo::items::{SortDirection, SortSpec};
use emby_db::repo::people::PersonRow;
use emby_db::repo::taxonomy::{GenreRow, TaxonomyIds, TaxonomyKind, VisibleTaxonomyValue};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashSet};

use crate::authentication::AuthenticatedUser;
use crate::browse::Browse;
use crate::browse::access::authorized_query_user_id;
use crate::browse::params::{
    csv_tokens, empty_items_value, favorite_filter, normalize_http_items_limit,
};
use crate::resource_ids::{parse_media_id, parse_optional_parent_id};
use emby_catalog::item_dto::stable_numeric_id;
use emby_catalog::taxonomy::{
    ResolvedTaxonomyScope, VIDEO_ITEM_TYPES, genre_base_item, genre_detail_item,
    genre_primary_tags, taxonomy_detail_item, taxonomy_id,
};
use emby_catalog::{
    people::{PersonRecord, person_record_from_stored, person_record_to_dto},
    projection::{ItemProjection, apply_image_options_to_values, item_projector},
    user_data::{attach_user_data, default_user_data_json, default_user_data_with_favorite},
};
use uuid::Uuid;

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
    #[serde(alias = "ids", alias = "IDs")]
    ids: Option<String>,
    #[serde(alias = "excludeItemIds", alias = "excludeitemids")]
    exclude_item_ids: Option<String>,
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
    #[serde(
        alias = "enableUserData",
        alias = "enableuserdata",
        deserialize_with = "optional_bool_ci"
    )]
    enable_user_data: Option<bool>,
    #[serde(
        alias = "enableImages",
        alias = "enableimages",
        deserialize_with = "optional_bool_ci"
    )]
    enable_images: Option<bool>,
    #[serde(alias = "enableImageTypes", alias = "enableimagetypes")]
    enable_image_types: Option<String>,
    #[serde(
        alias = "imageTypeLimit",
        alias = "imagetypelimit",
        deserialize_with = "emby_dto::paging::empty_i32_as_none"
    )]
    image_type_limit: Option<i32>,
}

impl TaxonomyQuery {
    fn numeric_ids(&self) -> TaxonomyIds {
        let mut requested = csv_tokens(self.ids.as_deref()).peekable();
        TaxonomyIds {
            include: requested
                .peek()
                .is_some()
                .then(|| requested.filter_map(parse_media_id).collect()),
            exclude: csv_tokens(self.exclude_item_ids.as_deref())
                .filter_map(parse_media_id)
                .collect(),
        }
    }

    // Studios expose a hash of their label. Tags expose the label itself.
    // Both dictionaries are small and already de-duplicated by PostgreSQL.
    fn filter_labels(&self, values: &mut Vec<&str>, public_id: impl Fn(&str) -> String) {
        let ids = |raw| {
            csv_tokens(raw)
                .map(str::to_lowercase)
                .collect::<HashSet<_>>()
        };
        let include = ids(self.ids.as_deref());
        let exclude = ids(self.exclude_item_ids.as_deref());
        if include.is_empty() && exclude.is_empty() {
            return;
        }
        values.retain(|name| {
            let id = public_id(name);
            (include.is_empty() || include.contains(&id)) && !exclude.contains(&id)
        });
    }

    fn load_primary(&self) -> bool {
        super::image_requested(
            self.enable_images,
            self.enable_image_types.as_deref(),
            self.image_type_limit,
            "Primary",
        )
    }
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

async fn resolve_taxonomy_scope(
    state: &Browse,
    viewer_user_id: Uuid,
    query: &TaxonomyQuery,
) -> AppResult<ResolvedTaxonomyScope> {
    resolve_facet_scope(
        state,
        viewer_user_id,
        parse_optional_parent_id(query.parent_id.as_deref())?,
        query.recursive.unwrap_or(true),
        query
            .include_item_types
            .as_deref()
            .and_then(parse_csv_lowercase),
        state.search_sort_flags().await.enable_pinyin_sort,
    )
    .await
}

pub(super) async fn resolve_facet_scope(
    state: &Browse,
    viewer_user_id: Uuid,
    parent_id: Option<i64>,
    recursive: bool,
    include_types: Option<Vec<String>>,
    enable_pinyin_sort: bool,
) -> AppResult<ResolvedTaxonomyScope> {
    let access =
        emby_catalog::access::UserAccessContext::load(state.catalog_access(), viewer_user_id)
            .await?;
    let membership = emby_catalog::virtual_libraries::resolve_virtual_library_scope(
        &state.db,
        parent_id,
        &access,
        viewer_user_id,
        include_types.clone(),
        enable_pinyin_sort,
    )
    .await?;
    Ok(ResolvedTaxonomyScope {
        access,
        membership,
        parent_id,
        recursive,
        include_types,
    })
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
    let user_id = taxonomy_user_id(auth, q.user_id.as_deref())?;
    let resolved = resolve_taxonomy_scope(state, user_id, q).await?;
    let ids = match kind {
        TaxonomyKind::Genres => q.numeric_ids(),
        _ => TaxonomyIds::default(),
    };
    Ok(resolved
        .scope()
        .list_values(&state.db, kind, VIDEO_ITEM_TYPES, ids)
        .await?)
}

pub(super) async fn visible_facet_spellings(
    state: &Browse,
    access: &emby_catalog::access::UserAccessContext,
    kind: TaxonomyKind,
) -> AppResult<Vec<String>> {
    emby_db::repo::taxonomy::visible_facet_spellings(
        &state.db,
        kind,
        VIDEO_ITEM_TYPES,
        &access.visible_library_ids,
        None,
        access.visibility_policy(),
    )
    .await
    .map_err(Into::into)
}

const STABLE_NUMERIC_ID_MODULUS: i64 = 2_147_483_647;

fn unresolved_genre_hashes(ids: &[i64], indexed: &[(i64, String)]) -> HashSet<i64> {
    let resolved: HashSet<_> = indexed.iter().map(|(id, _)| *id).collect();
    ids.iter()
        .copied()
        .filter(|id| (0..STABLE_NUMERIC_ID_MODULUS).contains(id) && !resolved.contains(id))
        .collect()
}

fn collect_matching_spellings<K, I, F>(
    spellings: Vec<String>,
    pending: &mut HashSet<K>,
    resolved: &mut Vec<String>,
    keys_for_name: F,
) -> bool
where
    K: Eq + std::hash::Hash,
    I: IntoIterator<Item = K>,
    F: Fn(&str) -> I,
{
    // Public numeric hashes have 31 bits; keep every local match in the same
    // scope batch before retiring matched keys from `pending`.
    let mut matched = HashSet::new();
    for name in spellings {
        let mut hit = false;
        for key in keys_for_name(&name) {
            if pending.contains(&key) {
                matched.insert(key);
                hit = true;
            }
        }
        if hit && !resolved.contains(&name) {
            resolved.push(name);
        }
    }
    pending.retain(|key| !matched.contains(key));
    pending.is_empty()
}

fn resolve_scoped_libraries_for_facet(
    visible: &[i64],
    query: &emby_db::repo::items::ItemQuery,
) -> Option<Vec<i64>> {
    match (&query.library_id, &query.library_ids) {
        (Some(id), _) if visible.contains(id) => Some(vec![*id]),
        (Some(_), _) => None,
        (None, Some(ids)) => Some(
            ids.iter()
                .copied()
                .filter(|id| visible.contains(id))
                .collect(),
        ),
        (None, None) => Some(visible.to_vec()),
    }
}

/// Two-phase spelling lookup shared by `GenreIds` and `StudioIds`:
/// 1. Check spellings inside the narrowed item-query sub-scope (`library_id` /
///    `library_ids`, `parent`, `item_types`).
/// 2. If any requested IDs remain unresolved and the sub-scope was narrower than
///    `access.visible_library_ids` (including when the sub-scope itself had empty
///    `scoped_libraries` or `types`), fall back to all visible libraries so
///    cross-library chips still resolve their case-variant spelling.
async fn resolve_scoped_facet_spellings<F>(
    state: &Browse,
    access: &emby_catalog::access::UserAccessContext,
    query: &emby_db::repo::items::ItemQuery,
    kind: TaxonomyKind,
    mut match_batch: F,
) -> AppResult<()>
where
    F: FnMut(Vec<String>) -> bool,
{
    let visible = access.visible_library_ids.as_slice();
    let Some(scoped_libraries) = resolve_scoped_libraries_for_facet(visible, query) else {
        return Ok(());
    };
    let parent = query
        .series_id
        .or(query.season_id)
        .map(|id| (id, true))
        .or_else(|| query.parent_id.map(|id| (id, false)));
    let include = query
        .item_types
        .as_deref()
        .unwrap_or(query.item_type.as_slice());
    let types: Vec<&str> = VIDEO_ITEM_TYPES
        .iter()
        .copied()
        .filter(|t| include.is_empty() || include.iter().any(|v| v.as_str() == *t))
        .collect();

    let mut all_matched = false;
    if !scoped_libraries.is_empty() && !types.is_empty() {
        let spellings = emby_db::repo::taxonomy::visible_facet_spellings(
            &state.db,
            kind,
            &types,
            &scoped_libraries,
            parent,
            access.visibility_policy(),
        )
        .await?;
        all_matched = match_batch(spellings);
    }
    let scoped = scoped_libraries.as_slice() != visible
        || parent.is_some()
        || types.as_slice() != VIDEO_ITEM_TYPES;
    if scoped && !all_matched && !visible.is_empty() {
        let all_spellings = visible_facet_spellings(state, access, kind).await?;
        let _ = match_batch(all_spellings);
    }
    Ok(())
}

pub(super) async fn genre_names_by_ids(
    state: &Browse,
    access: &emby_catalog::access::UserAccessContext,
    query: &emby_db::repo::items::ItemQuery,
    id_tokens: &[String],
) -> AppResult<Vec<String>> {
    let mut parsed_ids: Vec<i64> = id_tokens
        .iter()
        .filter_map(|token| parse_media_id(token))
        .collect();
    parsed_ids.sort_unstable();
    parsed_ids.dedup();
    if parsed_ids.is_empty() {
        return Ok(Vec::new());
    }
    let indexed = emby_db::repo::taxonomy::get_genre_names_by_ids(&state.db, &parsed_ids).await?;
    let mut pending = unresolved_genre_hashes(&parsed_ids, &indexed);
    let mut resolved: Vec<_> = indexed.into_iter().map(|(_, name)| name).collect();
    if pending.is_empty() {
        return Ok(resolved);
    }
    resolve_scoped_facet_spellings(state, access, query, TaxonomyKind::Genres, |spellings| {
        collect_matching_spellings(spellings, &mut pending, &mut resolved, |name| {
            [stable_numeric_id(&format!("genre:{name}"))]
        })
    })
    .await?;
    Ok(resolved)
}

pub(super) async fn studio_names_by_ids(
    state: &Browse,
    access: &emby_catalog::access::UserAccessContext,
    query: &emby_db::repo::items::ItemQuery,
    ids: &[String],
) -> AppResult<Vec<String>> {
    let mut pending: HashSet<_> = ids
        .iter()
        .filter(|id| match id.len() {
            16 => id.bytes().all(|b| b.is_ascii_hexdigit()),
            1..=10 => id.bytes().all(|b| b.is_ascii_digit()),
            _ => false,
        })
        .map(|id| id.to_ascii_lowercase())
        .collect();
    if pending.is_empty() {
        return Ok(Vec::new());
    }
    let mut resolved = Vec::new();
    resolve_scoped_facet_spellings(state, access, query, TaxonomyKind::Studios, |spellings| {
        collect_matching_spellings(spellings, &mut pending, &mut resolved, |name| {
            [
                taxonomy_id("Studio", name),
                stable_numeric_id(&format!("studio:{name}")).to_string(),
            ]
        })
    })
    .await?;
    Ok(resolved)
}

fn taxonomy_user_id(auth: &AuthenticatedUser, requested: Option<&str>) -> AppResult<Uuid> {
    authorized_query_user_id(auth, requested, "taxonomy")
}

fn include_taxonomy_user_data(query: &TaxonomyQuery) -> bool {
    query.enable_user_data != Some(false)
        && query
            .user_id
            .as_deref()
            .is_some_and(|value| !value.is_empty())
}

fn taxonomy_page(mut items: Vec<Value>, total: usize, q: &TaxonomyQuery) -> Value {
    apply_image_options_to_values(
        &mut items,
        q.enable_images,
        q.enable_image_types.as_deref(),
        q.image_type_limit,
    );
    json!({"Items": items, "TotalRecordCount": total})
}

async fn genre_taxonomy_result(
    state: &Browse,
    values: Vec<String>,
    q: &TaxonomyQuery,
) -> AppResult<Value> {
    let enable_chinese_search = state.search_sort_flags().await.enable_chinese_search;
    let page = paged_taxonomy_values(values, q, enable_chinese_search, LabelKind::Name);
    let records = ensure_genre_rows(state, &page.items).await?;
    // Generating a composite poster requires scanning candidate artwork and
    // decoding image files.  Do it only when that genre is opened/requested,
    // never in the latency-sensitive taxonomy listing.
    let primary_tags = if q.load_primary() {
        genre_primary_tags(&state.db, records.iter().map(|record| record.id)).await?
    } else {
        Default::default()
    };
    let items = records
        .into_iter()
        .map(|record| {
            let mut item = genre_base_item(&state.server_id, &record, &primary_tags);
            if include_taxonomy_user_data(q) {
                item["UserData"] = default_user_data_json();
            }
            item
        })
        .collect::<Vec<_>>();
    Ok(taxonomy_page(items, page.total, q))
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
    let user = taxonomy_user_id(auth, q.user_id.as_deref())?;
    let name = visible_taxonomy_value(state, user, requested_name, TaxonomyKind::Genres, q)
        .await?
        .name;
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
    let resolved = resolve_taxonomy_scope(state, viewer_user_id, q).await?;
    resolved
        .scope()
        .find_visible_value(&state.db, kind, VIDEO_ITEM_TYPES, requested_name)
        .await?
        .ok_or(AppError::MissingObject)
}

enum LabelKind {
    Name,
    Studio,
    Tag,
    Year,
}

fn paged_taxonomy_values(
    values: Vec<String>,
    q: &TaxonomyQuery,
    enable_chinese_search: bool,
    kind: LabelKind,
) -> PagedTaxonomyValues {
    let search = q
        .search_term
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let mut unique = BTreeMap::<String, &str>::new();
    for value in &values {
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
        // Dictionary SQL returns an unordered set. A label can also be its
        // public ID, so the chosen spelling must not depend on row order.
        let label = unique.entry(value.to_lowercase()).or_insert(value);
        *label = (*label).min(value);
    }
    let mut all_values: Vec<_> = unique.into_values().collect();
    // Compute public IDs from the same spelling that the response will expose.
    match kind {
        LabelKind::Studio => q.filter_labels(&mut all_values, |name| taxonomy_id("Studio", name)),
        LabelKind::Tag => q.filter_labels(&mut all_values, str::to_lowercase),
        LabelKind::Year => all_values.sort_by_key(|year| year.parse::<i32>().ok()),
        LabelKind::Name => {}
    }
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
        items: all_values
            .into_iter()
            .skip(start)
            .take(limit)
            .map(str::to_owned)
            .collect(),
        total: if q.enable_total_record_count == Some(false) {
            0
        } else {
            total
        },
    }
}

const PERSONS_DEFAULT_LIMIT: i64 = 2_000;
const PERSONS_MAX_LIMIT: i64 = 2_000;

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
    let resolved = resolve_taxonomy_scope(state, user_id, q).await?;
    let scope = resolved.scope();
    if scope.is_empty() {
        return Ok((Vec::new(), 0));
    }
    let search = q
        .search_term
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let enable_chinese_search = state.search_sort_flags().await.enable_chinese_search;
    let start = q.start_index.unwrap_or(0).max(0);
    let limit = q
        .limit
        .unwrap_or(PERSONS_DEFAULT_LIMIT)
        .clamp(0, PERSONS_MAX_LIMIT);
    let include_total = q.enable_total_record_count != Some(false);
    if limit == 0 && !include_total {
        return Ok((Vec::new(), 0));
    }
    let fields = super::person_list_fields(q.fields.as_deref(), q.load_primary(), !include_total);
    let person_ids = q.numeric_ids();
    let sort = SortSpec::parse(q.sort_by.as_deref(), q.sort_order.as_deref());
    let sort_by_date_created = sort.is_primary_date_created();
    let descending = sort.primary_direction.is_descending();
    if favorite.is_none()
        && include_total
        && person_ids.include.is_none()
        && person_ids.exclude.is_empty()
        && scope.can_use_fast_person_page(VIDEO_ITEM_TYPES, search)
    {
        let page = state
            .media_cache
            .person_directory_page(
                &state.db,
                scope.visible_library_ids,
                sort_by_date_created,
                descending,
                start,
                limit,
                fields,
            )
            .await?;
        return Ok((page.items, page.total_count));
    }
    let page = scope
        .list_person_page(
            &state.db,
            VIDEO_ITEM_TYPES,
            emby_db::repo::taxonomy::PersonPageQuery {
                search,
                enable_chinese_search,
                descending,
                by_date: sort_by_date_created,
                favorite: favorite.map(|value| (user_id, value)),
                start,
                limit,
                fields,
                ids: person_ids,
            },
        )
        .await?;
    Ok((page.items, if include_total { page.total_count } else { 0 }))
}

fn parse_csv_lowercase(value: &str) -> Option<Vec<String>> {
    let types: Vec<_> = value
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_ascii_lowercase)
        .collect();
    (!types.is_empty()).then_some(types)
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
        include_taxonomy_user_data(&q),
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
    let include_user_data = include_taxonomy_user_data(&q);
    let favorite_person_ids = if include_user_data && favorite.is_none() && !rows.is_empty() {
        let person_ids: Vec<i64> = rows.iter().map(|person| person.id).collect();
        emby_db::repo::people::favorite_ids(&state.db, user_id, &person_ids).await?
    } else {
        Default::default()
    };
    let server_id = Some(state.server_id.as_str());
    let mut items = Vec::with_capacity(rows.len());
    let mut project = item_projector(
        ItemProjection::Person,
        q.fields.as_deref(),
        q.enable_images,
        q.enable_image_types.as_deref(),
        q.image_type_limit,
    );
    for row in rows {
        let person_id = row.id;
        let mut item = project(person_record_to_dto(
            person_record_from_stored(row),
            server_id,
        ));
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

pub struct VisiblePerson {
    pub user_id: Uuid,
    pub record: PersonRecord,
    name: String,
    date_created: chrono::DateTime<chrono::Utc>,
    date_modified: chrono::DateTime<chrono::Utc>,
}

/// Name-based detail and portrait requests must select the same visible credit.
pub async fn visible_person(
    state: &Browse,
    auth: &AuthenticatedUser,
    name: &str,
    q: &TaxonomyQuery,
) -> AppResult<VisiblePerson> {
    let user_id = taxonomy_user_id(auth, q.user_id.as_deref())?;
    let found = visible_taxonomy_value(state, user_id, name, TaxonomyKind::People, q).await?;
    let stored = found
        .person
        .ok_or_else(|| AppError::InternalError("Missing scoped person profile".into()))?;
    Ok(VisiblePerson {
        user_id,
        date_modified: stored.date_modified,
        record: person_record_from_stored(stored),
        name: found.name,
        date_created: found.date_created,
    })
}

pub async fn get_person(
    state: Browse,
    auth: AuthenticatedUser,
    name: String,
    q: TaxonomyQuery,
) -> AppResult<Value> {
    let found = visible_person(&state, &auth, &name, &q).await?;
    let mut person = person_record_to_dto(found.record, Some(&state.server_id));
    if include_taxonomy_user_data(&q) {
        attach_user_data(state.catalog_access(), &mut person, found.user_id).await?;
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
        found.date_modified,
        include_taxonomy_user_data(&q),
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
    let page = paged_taxonomy_values(values, &q, enable_chinese_search, LabelKind::Studio);
    let user_data = include_taxonomy_user_data(&q);
    let items = page
        .items
        .iter()
        .map(|name| taxonomy_item("Studio", name, &state.server_id, user_data))
        .collect();
    Ok(taxonomy_page(items, page.total, &q))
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
        include_taxonomy_user_data(&q),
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
    let resolved = resolve_taxonomy_scope(&state, policy_user_id, &q).await?;
    let rows = resolved.scope().list_official_ratings(&state.db).await?;
    let enable_chinese_search = state.search_sort_flags().await.enable_chinese_search;
    let page = paged_taxonomy_values(rows, &q, enable_chinese_search, LabelKind::Name);
    let ratings: Vec<Value> = page.items.iter().map(|r| json!({ "Name": r })).collect();
    Ok(json!({
        "Items": ratings,
        "TotalRecordCount": page.total
    }))
}

/// Pure read-only lookup for genre image routes: verifies visibility in scope
/// and resolves an already-existing `taxonomy_items` row without inserting one.
pub async fn visible_genre_id(
    state: &Browse,
    auth: &AuthenticatedUser,
    name: &str,
    query: &TaxonomyQuery,
) -> AppResult<Option<i64>> {
    let user = taxonomy_user_id(auth, query.user_id.as_deref())?;
    let visible = visible_taxonomy_value(state, user, name, TaxonomyKind::Genres, query).await?;
    Ok(
        emby_db::repo::taxonomy::find_genre_by_name(&state.db, &visible.name)
            .await?
            .map(|row| row.id),
    )
}

pub use emby_db::repo::taxonomy::DictionaryKind;

pub async fn list_tag_dictionary(
    state: Browse,
    auth: AuthenticatedUser,
    q: TaxonomyQuery,
    kind: DictionaryKind,
) -> AppResult<Value> {
    let user_id = taxonomy_user_id(&auth, q.user_id.as_deref())?;
    let resolved = resolve_taxonomy_scope(&state, user_id, &q).await?;
    let values = resolved
        .scope()
        .list_dictionary_values(&state.db, kind, VIDEO_ITEM_TYPES)
        .await?;
    let chinese = q.search_term.is_some() && state.search_sort_flags().await.enable_chinese_search;
    let labels = match kind {
        DictionaryKind::Years => LabelKind::Year,
        DictionaryKind::Tags => LabelKind::Tag,
        _ => LabelKind::Name,
    };
    let page = paged_taxonomy_values(values, &q, chinese, labels);
    let items: Vec<_> = page
        .items
        .into_iter()
        .map(|name| {
            if matches!(kind, DictionaryKind::Years) {
                json!({"Name": name})
            } else {
                json!({"Name": name, "Id": name})
            }
        })
        .collect();
    Ok(json!({"Items": items, "TotalRecordCount": page.total}))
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
    use emby_db::repo::items::ItemQuery;
    use emby_dto::base_item::BaseItemDto;
    use emby_dto::query::QueryResult;

    let user_id = taxonomy_user_id(&auth, q.user_id.as_deref())?;
    let access =
        emby_catalog::access::UserAccessContext::load(state.catalog_access(), user_id).await?;
    let start_index = q.start_index.unwrap_or(0).max(0);
    let mut query = ItemQuery {
        item_type: Some("Trailer".into()),
        start_index,
        limit: Some(normalize_http_items_limit(q.limit)),
        ..Default::default()
    };
    access.apply_to_item_query(&mut query);
    let result = emby_db::repo::items::query_items(&state.db, &query).await?;
    let items: Vec<BaseItemDto> = result
        .items
        .into_iter()
        .map(|row| access.item_dto(row, &state.server_id))
        .collect();
    let total = result.total_count as i32;
    Ok(QueryResult {
        items,
        total_record_count: total,
        start_index: start_index.min(i64::from(i32::MAX)) as i32,
    })
}

#[cfg(test)]
mod tests {
    use super::{
        LabelKind, TaxonomyQuery, default_user_data_json, paged_taxonomy_values,
        taxonomy_detail_item, taxonomy_requested_is_favorite,
    };
    use chrono::TimeZone;
    use serde_json::json;

    #[test]
    fn tag_dictionary_folds_unicode_case_before_counting_and_paging() {
        let query = TaxonomyQuery {
            start_index: Some(1),
            limit: Some(1),
            ..Default::default()
        };
        for names in [["ÉTÉ", "été"], ["été", "ÉTÉ"]] {
            let values = vec![names[0].into(), names[1].into(), "Aventure".into()];
            let page = paged_taxonomy_values(values, &query, false, LabelKind::Tag);
            assert_eq!(page.total, 2);
            assert_eq!(page.items, ["ÉTÉ"]);
        }
    }

    #[test]
    fn public_ids_use_the_trimmed_representative_label() {
        for (kind, id) in [
            (LabelKind::Studio, super::taxonomy_id("Studio", "ÉTÉ")),
            (LabelKind::Tag, "été".to_owned()),
        ] {
            let query = TaxonomyQuery {
                ids: Some(id),
                ..Default::default()
            };
            let values = vec!["été".into(), "\u{3000}ÉTÉ\t".into(), "Other".into()];
            let page = paged_taxonomy_values(values, &query, false, kind);
            assert_eq!(page.total, 1);
            assert_eq!(page.items, ["ÉTÉ"]);
        }
    }

    #[test]
    fn person_projection_only_reads_requested_avatars() {
        for (enabled, types, limit, read) in [
            (None, None, None, true),
            (Some(false), Some("Primary"), None, false),
            (None, Some("Logo"), None, false),
            (None, None, Some(0), false),
            (Some(true), Some("Logo, primary"), Some(1), true),
        ] {
            let query = TaxonomyQuery {
                enable_images: enabled,
                enable_image_types: types.map(str::to_owned),
                image_type_limit: limit,
                ..Default::default()
            };
            let fields = super::super::person_list_fields(None, query.load_primary(), false);
            assert_eq!(fields.skip_images, !read);
        }
    }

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

    #[test]
    fn empty_user_id_falls_back_to_authenticated_user_and_trailers_limit_is_capped() {
        use super::{TrailersQuery, normalize_http_items_limit, taxonomy_user_id};
        use crate::authentication::AuthenticatedUser;
        use crate::browse::params::MAX_HTTP_ITEMS_LIMIT;
        use crate::error::AppError;
        use uuid::Uuid;

        let caller_id = Uuid::new_v4();
        let other_id = Uuid::new_v4();
        let regular_auth = AuthenticatedUser {
            user_id: caller_id,
            user_name: None,
            is_admin: false,
            is_api_key: false,
            device_id: String::new(),
            client_name: None,
            token: String::new(),
            session_id: String::new(),
        };
        let admin_auth = AuthenticatedUser {
            is_admin: true,
            ..regular_auth.clone()
        };

        let tax_empty: TaxonomyQuery = serde_urlencoded::from_str("UserId=").unwrap();
        assert_eq!(tax_empty.user_id.as_deref(), Some(""));
        assert_eq!(
            taxonomy_user_id(&regular_auth, tax_empty.user_id.as_deref()).unwrap(),
            caller_id
        );

        let trailers_empty: TrailersQuery = serde_urlencoded::from_str("UserId=").unwrap();
        assert_eq!(trailers_empty.user_id.as_deref(), Some(""));
        assert_eq!(
            taxonomy_user_id(&regular_auth, trailers_empty.user_id.as_deref()).unwrap(),
            caller_id
        );
        assert_eq!(
            normalize_http_items_limit(trailers_empty.limit),
            MAX_HTTP_ITEMS_LIMIT
        );

        let trailers_huge: TrailersQuery = serde_urlencoded::from_str("Limit=999999").unwrap();
        assert_eq!(
            normalize_http_items_limit(trailers_huge.limit),
            MAX_HTTP_ITEMS_LIMIT
        );
        assert_eq!(normalize_http_items_limit(Some(0)), 0);
        assert_eq!(normalize_http_items_limit(Some(-1)), 0);

        assert_eq!(
            taxonomy_user_id(&admin_auth, Some(&other_id.to_string())).unwrap(),
            other_id
        );
        assert!(matches!(
            taxonomy_user_id(&regular_auth, Some(&other_id.to_string())),
            Err(AppError::Forbidden(_))
        ));
        assert!(matches!(
            taxonomy_user_id(&admin_auth, Some("not-a-uuid")),
            Err(AppError::InvalidMediaId)
        ));
    }

    #[test]
    fn scoped_facet_spelling_helpers_preserve_subscope_and_fallback_boundaries() {
        use super::{
            collect_matching_spellings, resolve_scoped_libraries_for_facet, stable_numeric_id,
            taxonomy_id, unresolved_genre_hashes,
        };
        use emby_db::repo::items::ItemQuery;
        use std::collections::HashSet;

        let hash = stable_numeric_id("genre:Drama");
        let indexed = [(42, "Comedy".to_owned())];
        let mut pending = unresolved_genre_hashes(&[42, hash], &indexed);
        assert_eq!(pending, HashSet::from([hash]));
        let mut names = vec!["Comedy".to_owned()];
        let done =
            collect_matching_spellings(vec!["Drama".into()], &mut pending, &mut names, |name| {
                [stable_numeric_id(&format!("genre:{name}"))]
            });
        assert!(done);
        assert!(pending.is_empty());
        assert_eq!(names, ["Comedy", "Drama"]);
        assert_eq!(
            unresolved_genre_hashes(&[42, 99], &indexed),
            HashSet::from([99])
        );

        let studio_hex = taxonomy_id("Studio", "Warner Bros.");
        let studio_num = stable_numeric_id("studio:A24").to_string();
        let mut studio_pending = HashSet::from([studio_hex, studio_num]);
        let mut studio_names = Vec::new();
        assert!(!collect_matching_spellings(
            vec!["Warner Bros.".into()],
            &mut studio_pending,
            &mut studio_names,
            |name| [
                taxonomy_id("Studio", name),
                stable_numeric_id(&format!("studio:{name}")).to_string()
            ],
        ));
        assert_eq!(studio_names, ["Warner Bros."]);
        assert!(collect_matching_spellings(
            vec!["A24".into()],
            &mut studio_pending,
            &mut studio_names,
            |name| [
                taxonomy_id("Studio", name),
                stable_numeric_id(&format!("studio:{name}")).to_string()
            ],
        ));
        assert_eq!(studio_names, ["Warner Bros.", "A24"]);

        let visible = [10, 20, 30];
        // Explicit unauthorized library_id must return None (never widen to visible).
        let unauthorized_lib = ItemQuery {
            library_id: Some(99),
            ..Default::default()
        };
        assert_eq!(
            resolve_scoped_libraries_for_facet(&visible, &unauthorized_lib),
            None
        );

        // Authorized library_id narrows to that single library.
        let single_lib = ItemQuery {
            library_id: Some(20),
            library_ids: Some(vec![10, 20]),
            ..Default::default()
        };
        assert_eq!(
            resolve_scoped_libraries_for_facet(&visible, &single_lib),
            Some(vec![20])
        );

        // `query.library_ids` intersects with visible; when intersection is empty,
        // returns `Some(vec![])` (not `None`) so Phase 2 can still fall back to visible.
        let subset_libs = ItemQuery {
            library_ids: Some(vec![20, 99]),
            ..Default::default()
        };
        assert_eq!(
            resolve_scoped_libraries_for_facet(&visible, &subset_libs),
            Some(vec![20])
        );
        let empty_subscope = ItemQuery {
            library_ids: Some(vec![99]),
            ..Default::default()
        };
        assert_eq!(
            resolve_scoped_libraries_for_facet(&visible, &empty_subscope),
            Some(Vec::new())
        );
    }

    #[tokio::test]
    async fn tag_dictionary_and_trailers_use_unified_taxonomy_user_id_parser() {
        use super::{DictionaryKind, TrailersQuery, find_trailers, list_tag_dictionary};
        use crate::authentication::AuthenticatedUser;
        use crate::error::AppError;
        use uuid::Uuid;

        let state = crate::runtime::tests::test_state().browse();
        let caller_id = Uuid::new_v4();
        let other_id = Uuid::new_v4();
        let regular_auth = AuthenticatedUser {
            user_id: caller_id,
            user_name: None,
            is_admin: false,
            is_api_key: false,
            device_id: String::new(),
            client_name: None,
            token: String::new(),
            session_id: String::new(),
        };
        let admin_auth = AuthenticatedUser {
            is_admin: true,
            ..regular_auth.clone()
        };

        for kind in [DictionaryKind::Tags, DictionaryKind::Years] {
            let err = list_tag_dictionary(
                state.clone(),
                regular_auth.clone(),
                TaxonomyQuery {
                    user_id: Some(other_id.to_string()),
                    ..Default::default()
                },
                kind,
            )
            .await
            .unwrap_err();
            assert!(matches!(err, AppError::Forbidden(_)));

            let malformed = list_tag_dictionary(
                state.clone(),
                admin_auth.clone(),
                TaxonomyQuery {
                    user_id: Some("bad-guid".into()),
                    ..Default::default()
                },
                kind,
            )
            .await
            .unwrap_err();
            assert!(matches!(malformed, AppError::InvalidMediaId));
        }

        let forbidden = find_trailers(
            state.clone(),
            regular_auth,
            TrailersQuery {
                user_id: Some(other_id.to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(forbidden, AppError::Forbidden(_)));

        let malformed = find_trailers(
            state,
            admin_auth,
            TrailersQuery {
                user_id: Some("bad-guid".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(malformed, AppError::InvalidMediaId));
    }
}
