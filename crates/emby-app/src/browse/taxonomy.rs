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
use crate::browse::access::parse_emby_query_user_id;
use crate::browse::params::{csv_tokens, empty_items_value, favorite_filter};
use crate::resource_ids::{parse_media_id, parse_optional_parent_id};
use emby_catalog::taxonomy::{
    VIDEO_ITEM_TYPES, genre_base_item, genre_detail_item, genre_primary_tags, taxonomy_detail_item,
    taxonomy_id,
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

struct ResolvedTaxonomyScope {
    access: emby_catalog::access::UserAccessContext,
    parent_id: Option<i64>,
    include_types: Option<Vec<String>>,
    scoped_entity_ids: Option<Vec<i64>>,
    rule: Option<Box<emby_db::repo::items::ItemQuery>>,
    force_empty: bool,
}

async fn resolve_taxonomy_scope(
    state: &Browse,
    viewer_user_id: Uuid,
    query: &TaxonomyQuery,
) -> AppResult<ResolvedTaxonomyScope> {
    use emby_catalog::virtual_libraries::ResolvedVirtualScope;
    let parent_id = parse_optional_parent_id(query.parent_id.as_deref())?;
    let include_types = query
        .include_item_types
        .as_deref()
        .and_then(parse_csv_lowercase);
    let access =
        emby_catalog::access::UserAccessContext::load(state.catalog_access(), viewer_user_id)
            .await?;
    match emby_catalog::virtual_libraries::resolve_virtual_library_scope(
        &state.db,
        parent_id,
        &access,
        viewer_user_id,
        include_types.clone(),
        state.search_sort_flags().await.enable_pinyin_sort,
    )
    .await?
    {
        ResolvedVirtualScope::Empty => Ok(ResolvedTaxonomyScope {
            rule: None,
            access,
            parent_id: None,
            include_types: None,
            scoped_entity_ids: Some(Vec::new()),
            force_empty: true,
        }),
        ResolvedVirtualScope::UnboundedRule {
            effective_library_ids,
            allowed_lowercase_types,
            query,
        } => {
            let mut access = access;
            access.visible_library_ids = effective_library_ids;
            Ok(ResolvedTaxonomyScope {
                access,
                parent_id: None,
                include_types: Some(allowed_lowercase_types),
                scoped_entity_ids: None,
                rule: Some(query),
                force_empty: false,
            })
        }
        ResolvedVirtualScope::Materialized(scope) => {
            let mut access = access;
            access.visible_library_ids = scope.effective_library_ids;
            Ok(ResolvedTaxonomyScope {
                access,
                parent_id: None,
                include_types: Some(scope.allowed_lowercase_types),
                scoped_entity_ids: Some(scope.matched_entity_ids),
                rule: None,
                force_empty: false,
            })
        }
        ResolvedVirtualScope::Physical => Ok(ResolvedTaxonomyScope {
            rule: None,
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
    let user_id = taxonomy_user_id(auth, q.user_id.as_deref())?;
    let resolved = resolve_taxonomy_scope(state, user_id, q).await?;
    if resolved.force_empty {
        return Ok(Vec::new());
    }
    let recursive = q.recursive.unwrap_or(true);
    let ids = match kind {
        TaxonomyKind::Genres => q.numeric_ids(),
        _ => TaxonomyIds::default(),
    };
    if let Some(rule) = resolved.rule.as_deref() {
        return Ok(emby_db::repo::taxonomy::list_values_for_virtual_rule(
            &state.db,
            kind,
            VIDEO_ITEM_TYPES,
            &resolved.access.visible_library_ids,
            resolved.include_types.as_deref(),
            resolved.access.visibility_policy(),
            rule,
            ids,
        )
        .await?);
    }
    emby_db::repo::taxonomy::list_values_scoped_with_policy(
        &state.db,
        kind,
        VIDEO_ITEM_TYPES,
        &resolved.access.visible_library_ids,
        resolved.include_types.as_deref(),
        resolved.parent_id,
        recursive,
        resolved.access.visibility_policy(),
        resolved.scoped_entity_ids.as_deref(),
        ids,
    )
    .await
    .map_err(Into::into)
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

/// The two public ID formats hash the spelling, while item filters match the
/// name case-insensitively. A chip from a different library can therefore use
/// a spelling absent from this parent. Only unresolved IDs need that lookup.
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
    let visible = access.visible_library_ids.as_slice();
    let libraries = match &query.library_id {
        Some(id) if visible.contains(id) => std::slice::from_ref(id),
        Some(_) => return Ok(Vec::new()),
        None => visible,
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
    let types: Vec<_> = VIDEO_ITEM_TYPES
        .iter()
        .copied()
        .filter(|kind| include.is_empty() || include.iter().any(|value| value.as_str() == *kind))
        .collect();
    let candidates = emby_db::repo::taxonomy::visible_facet_spellings(
        &state.db,
        TaxonomyKind::Studios,
        &types,
        libraries,
        parent,
        access.visibility_policy(),
    )
    .await?;
    if candidates.is_empty() {
        return Ok(Vec::new());
    }
    let mut found = matching_studio_names(candidates, &mut pending);
    let scoped = libraries != visible || parent.is_some() || types != VIDEO_ITEM_TYPES;
    if scoped && !pending.is_empty() {
        let other = visible_facet_spellings(state, access, TaxonomyKind::Studios).await?;
        found.extend(matching_studio_names(other, &mut pending));
    }
    Ok(found)
}

fn matching_studio_names(mut names: Vec<String>, pending: &mut HashSet<String>) -> Vec<String> {
    // The numeric ID has just 31 bits. Preserve all local matches if two
    // different names happen to share the same ID.
    let mut matched = HashSet::new();
    names.retain(|name| {
        let hex = taxonomy_id("Studio", name);
        let numeric =
            emby_catalog::item_dto::stable_numeric_id(&format!("studio:{name}")).to_string();
        let mut found = false;
        for id in [hex, numeric] {
            if pending.contains(&id) {
                matched.insert(id);
                found = true;
            }
        }
        found
    });
    pending.retain(|id| !matched.contains(id));
    names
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
    if resolved.force_empty {
        return Err(AppError::MissingObject);
    }
    if let Some(rule) = resolved.rule.as_deref() {
        return emby_db::repo::taxonomy::find_visible_value_for_virtual_rule(
            &state.db,
            kind,
            &resolved.access.visible_library_ids,
            VIDEO_ITEM_TYPES,
            resolved.include_types.as_deref(),
            requested_name,
            resolved.access.visibility_policy(),
            rule,
        )
        .await?
        .ok_or(AppError::MissingObject);
    }
    let found = emby_db::repo::taxonomy::find_visible_value_scoped_with_policy(
        &state.db,
        kind,
        &resolved.access.visible_library_ids,
        VIDEO_ITEM_TYPES,
        resolved.include_types.as_deref(),
        resolved.parent_id,
        q.recursive.unwrap_or(true),
        requested_name,
        resolved.access.visibility_policy(),
        resolved.scoped_entity_ids.as_deref(),
    )
    .await?
    .ok_or(AppError::MissingObject)?;
    Ok(found)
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
    if let Some(is_favorite) = favorite {
        // Favorites are identity-based and user-specific. Never cache them
        // as a shared directory page.
        let filter = emby_db::repo::people::PeopleFavoriteFilter {
            person_ids,
            user_id,
            is_favorite,
            include_item_types: resolved.include_types.as_deref(),
            parent_id: resolved.parent_id,
            recursive,
            entity_ids: resolved.scoped_entity_ids.as_deref(),
            rule: resolved.rule.as_deref(),
        };
        return Ok(emby_db::repo::people::people_page(
            &state.db,
            &resolved.access.visible_library_ids,
            resolved.access.visibility_policy(),
            Some(&filter),
            search,
            enable_chinese_search,
            sort_by_date_created,
            descending,
            false,
            start,
            limit,
            include_total,
            Some(fields),
        )
        .await?);
    }
    if include_total
        && person_ids.include.is_none()
        && person_ids.exclude.is_empty()
        && resolved.rule.is_none()
        && resolved.access.block_unrated.is_empty()
        && emby_db::repo::taxonomy::can_use_fast_person_taxonomy(
            VIDEO_ITEM_TYPES,
            resolved.include_types.as_deref(),
            resolved.parent_id,
            resolved.access.parental_rating_limit,
            resolved.access.policy_tags(),
            resolved.scoped_entity_ids.as_deref(),
            search,
        )
    {
        let page = state
            .media_cache
            .person_directory_page(
                &state.db,
                &resolved.access.visible_library_ids,
                sort_by_date_created,
                descending,
                start,
                limit,
                fields,
            )
            .await?;
        return Ok((page.items, page.total_count));
    }
    let page = if sort_by_date_created {
        emby_db::repo::people::list_person_page_scoped_by_date(
            &state.db,
            &resolved.access.visible_library_ids,
            resolved.access.visibility_policy(),
            emby_db::repo::people::PersonDirectoryScope {
                video_item_types: VIDEO_ITEM_TYPES,
                include_item_types: resolved.include_types.as_deref(),
                parent_id: resolved.parent_id,
                recursive,
                scoped_entity_ids: resolved.scoped_entity_ids.as_deref(),
                rule: resolved.rule.as_deref(),
                search,
                enable_chinese_search,
                person_ids,
                descending,
            },
            start,
            limit,
            fields,
        )
        .await?
    } else if let Some(rule) = resolved.rule.as_deref() {
        emby_db::repo::taxonomy::list_person_page_for_virtual_rule(
            &state.db,
            VIDEO_ITEM_TYPES,
            &resolved.access.visible_library_ids,
            resolved.include_types.as_deref(),
            resolved.access.visibility_policy(),
            rule,
            search,
            enable_chinese_search,
            descending,
            start,
            limit,
            fields,
            person_ids,
        )
        .await?
    } else {
        emby_db::repo::taxonomy::list_person_page_scoped_with_policy(
            &state.db,
            VIDEO_ITEM_TYPES,
            &resolved.access.visible_library_ids,
            resolved.include_types.as_deref(),
            resolved.parent_id,
            recursive,
            resolved.access.visibility_policy(),
            resolved.scoped_entity_ids.as_deref(),
            search,
            enable_chinese_search,
            descending,
            start,
            limit,
            fields,
            person_ids,
        )
        .await?
    };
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
        let dto = person_record_to_dto(person_record_from_stored(row), server_id);
        let mut item = project(dto);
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
    if resolved.force_empty {
        return Ok(empty_items_value());
    }
    let rows = if let Some(rule) = resolved.rule.as_deref() {
        emby_db::repo::taxonomy::list_official_ratings_for_virtual_rule(
            &state.db,
            &resolved.access.visible_library_ids,
            resolved.include_types.as_deref(),
            resolved.access.visibility_policy(),
            rule,
        )
        .await?
    } else {
        emby_db::repo::taxonomy::list_official_ratings_scoped_with_policy(
            &state.db,
            &resolved.access.visible_library_ids,
            resolved.include_types.as_deref(),
            resolved.parent_id,
            q.recursive.unwrap_or(true),
            resolved.access.visibility_policy(),
            resolved.scoped_entity_ids.as_deref(),
        )
        .await?
    };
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
    let user_id = requested_user_id(&auth, q.user_id.as_deref())?;
    let resolved = resolve_taxonomy_scope(&state, user_id, &q).await?;
    if resolved.force_empty {
        return Ok(empty_items_value());
    }
    let values = if let Some(rule) = resolved.rule.as_deref() {
        emby_db::repo::taxonomy::list_dictionary_values_for_virtual_rule(
            &state.db,
            kind,
            VIDEO_ITEM_TYPES,
            &resolved.access.visible_library_ids,
            resolved.include_types.as_deref(),
            resolved.access.visibility_policy(),
            rule,
        )
        .await?
    } else {
        emby_db::repo::taxonomy::list_dictionary_values_scoped_with_policy(
            &state.db,
            kind,
            VIDEO_ITEM_TYPES,
            &resolved.access.visible_library_ids,
            resolved.include_types.as_deref(),
            resolved.parent_id,
            q.recursive.unwrap_or(true),
            resolved.access.visibility_policy(),
            resolved.scoped_entity_ids.as_deref(),
        )
        .await?
    };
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

    let user_id = requested_user_id(&auth, q.user_id.as_deref())?;
    let access =
        emby_catalog::access::UserAccessContext::load(state.catalog_access(), user_id).await?;
    let start_index = q.start_index.unwrap_or(0).max(0);
    let mut query = ItemQuery {
        item_type: Some("Trailer".into()),
        start_index,
        limit: q.limit,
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
}
