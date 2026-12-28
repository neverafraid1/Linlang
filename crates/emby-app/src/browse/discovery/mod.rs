//! MoviesService + TvShowsService + SuggestionsService route handlers.

mod recommendations;
pub use recommendations::*;
mod shows;
pub use shows::*;
mod ancestors;
pub use ancestors::*;

use crate::error::{AppError, AppResult};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::Digest;
use std::{collections::HashMap, sync::OnceLock, time::Duration};
use uuid::Uuid;

use crate::authentication::AuthenticatedUser;
use crate::browse::Browse;
use crate::browse::access::{
    UserAccessContext, parse_emby_query_user_id, require_admin, require_item_access,
    require_item_row_access_with_context,
};
use crate::browse::{
    ItemListOptions,
    params::{catalog_cache_key_fragment, empty_items_value, favorite_filter, played_filter},
};
use crate::resource_ids::{
    NONEXISTENT_MEDIA_ID, is_well_formed_media_id, parse_media_id, parse_optional_parent_id,
    resolve_media_resource_kind_cached,
};
use emby_catalog::SearchSortFlags;
use emby_catalog::{
    access::find_person_record_for_user,
    feeds::{next_up_episode_rows_projected, next_up_global_scoped_episode_rows_projected},
    projection::{
        ItemProjection, project_items_with_image_options, rows_to_list_dtos_with_server_id,
    },
};
use emby_core::state::MediaResourceKind;
use emby_db::{
    models::MediaItemRow,
    repo::{
        episode_catalog::{VirtualEpisode, VirtualEpisodeKind},
        items::ItemQuery,
    },
};
use emby_dto::{base_item::BaseItemDto, enums::LocationType};

#[derive(Deserialize, Serialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub struct BrowseQuery {
    #[serde(alias = "userId", alias = "userid", alias = "UserID")]
    user_id: Option<String>,
    #[serde(alias = "seriesId", alias = "seriesid", alias = "SeriesID")]
    series_id: Option<String>,
    #[serde(alias = "seasonId", alias = "seasonid", alias = "SeasonID")]
    season_id: Option<String>,
    #[serde(alias = "parentId", alias = "parentid", alias = "ParentID")]
    parent_id: Option<String>,
    #[serde(alias = "startIndex", alias = "startindex")]
    #[serde(deserialize_with = "emby_dto::paging::empty_i64_as_none")]
    start_index: Option<i64>,
    #[serde(alias = "limit")]
    #[serde(deserialize_with = "emby_dto::paging::empty_i64_as_none")]
    limit: Option<i64>,
    #[serde(alias = "categoryLimit", alias = "categorylimit")]
    category_limit: Option<String>,
    #[serde(alias = "itemLimit", alias = "itemlimit")]
    item_limit: Option<String>,
    #[serde(alias = "sortBy", alias = "sortby")]
    sort_by: Option<String>,
    #[serde(alias = "sortOrder", alias = "sortorder")]
    sort_order: Option<String>,
    #[serde(alias = "searchTerm", alias = "searchterm")]
    search_term: Option<String>,
    #[serde(alias = "filters")]
    filters: Option<String>,
    #[serde(alias = "isPlayed", alias = "isplayed")]
    is_played: Option<bool>,
    #[serde(alias = "isFavorite", alias = "isfavorite")]
    is_favorite: Option<bool>,
    #[serde(alias = "hasOverview", alias = "hasoverview")]
    has_overview: Option<bool>,
    #[serde(alias = "hasSubtitles", alias = "hassubtitles")]
    has_subtitles: Option<bool>,
    #[serde(alias = "inheritFromParent", alias = "inheritfromparent")]
    inherit_from_parent: Option<bool>,
    #[serde(alias = "isSpecialSeason", alias = "isspecialseason")]
    is_special_season: Option<bool>,
    #[serde(alias = "fields")]
    fields: Option<String>,
    #[serde(alias = "enableImages", alias = "enableimages")]
    enable_images: Option<bool>,
    #[serde(alias = "enableImageTypes", alias = "enableimagetypes")]
    enable_image_types: Option<String>,
    #[serde(alias = "imageTypeLimit", alias = "imagetypelimit")]
    #[serde(deserialize_with = "emby_dto::paging::empty_i32_as_none")]
    image_type_limit: Option<i32>,
    #[serde(alias = "enableUserData", alias = "enableuserdata")]
    enable_user_data: Option<bool>,
    #[serde(alias = "enableTotalRecordCount", alias = "enabletotalrecordcount")]
    enable_total_record_count: Option<bool>,
    #[serde(rename = "Ids", alias = "ids", alias = "IDs")]
    ids: Option<String>,
    #[serde(alias = "excludeItemIds", alias = "excludeitemids")]
    exclude_item_ids: Option<String>,
    #[serde(alias = "startItemId", alias = "startitemid")]
    start_item_id: Option<String>,
    #[serde(alias = "adjacentTo", alias = "adjacentto")]
    adjacent_to: Option<String>,
    #[serde(alias = "season")]
    season: Option<String>,
}

impl BrowseQuery {
    fn list_options(
        &self,
        projection: ItemProjection,
        include_tv_counts: bool,
    ) -> ItemListOptions<'_> {
        ItemListOptions {
            projection,
            fields: self.fields.as_deref(),
            enable_images: self.enable_images,
            enable_image_types: self.enable_image_types.as_deref(),
            image_type_limit: self.image_type_limit,
            enable_user_data: self.enable_user_data,
            include_tv_counts,
        }
    }
}

/// GET /Videos/{id}/AdditionalParts — 多段视频兼容入口。
pub async fn get_video_additional_parts(
    state: Browse,
    auth: AuthenticatedUser,
    id: String,
    q: BrowseQuery,
) -> AppResult<Value> {
    let uid = parse_browse_resource_id(&id, "Invalid item ID")?;
    let item = require_item_access(state.catalog_access(), auth.user_id, uid).await?;
    let Some(item_path) = item.path.as_deref() else {
        return Ok(empty_items_value());
    };
    let Some(current_part) = multipart_info(item_path) else {
        return Ok(empty_items_value());
    };
    let Some(parent_dir) = std::path::Path::new(item_path)
        .parent()
        .map(|p| p.to_string_lossy().to_string())
        .filter(|p| !p.is_empty())
    else {
        return Ok(empty_items_value());
    };
    let sibling_paths = emby_db::repo::items::list_library_paths_under_prefix(
        &state.db,
        item.library_id,
        &parent_dir,
        1_000,
    )
    .await?;
    let matching_paths: Vec<String> = sibling_paths
        .into_iter()
        .filter(|sibling_path| {
            sibling_path != item_path
                && multipart_info(sibling_path).is_some_and(|info| {
                    info.dir_key == current_part.dir_key && info.base_key == current_part.base_key
                })
        })
        .collect();
    if matching_paths.is_empty() {
        return Ok(empty_items_value());
    }
    let matching_ids: Vec<i64> = emby_db::repo::items::get_scanner_items_by_paths(
        &state.db,
        item.library_id,
        &matching_paths,
    )
    .await?
    .into_iter()
    .map(|row| row.id)
    .filter(|id| *id != item.id)
    .collect();
    if matching_ids.is_empty() {
        return Ok(empty_items_value());
    }

    let access = UserAccessContext::load(state.catalog_access(), auth.user_id).await?;
    let mut query = ItemQuery {
        library_id: Some(item.library_id),
        item_type: Some(item.r#type.clone()),
        ids: Some(matching_ids),
        sort_by: Some("SortName".into()),
        sort_order: Some("Ascending".into()),
        limit: Some(100),
        ..Default::default()
    };
    access.apply_to_item_query(&mut query);
    query.library_ids = None;
    query.lite_projection =
        crate::browse::can_use_lite_projection_for(ItemProjection::Browse, q.fields.as_deref());
    let result = emby_db::repo::items::query_items(&state.db, &query).await?;
    let mut part_rows = result
        .items
        .into_iter()
        .filter_map(|row| {
            if row.id == item.id {
                return None;
            }
            let info = row.path.as_deref().and_then(multipart_info)?;
            (info.dir_key == current_part.dir_key && info.base_key == current_part.base_key)
                .then_some((info.part_number, row))
        })
        .collect::<Vec<_>>();
    part_rows.sort_by_key(|(part_number, _)| *part_number);

    let items = rows_to_list_dtos_with_server_id(
        part_rows.into_iter().map(|(_, row)| row).collect(),
        Some(state.server_id.as_str()),
        ItemProjection::Browse,
        q.fields.as_deref(),
    );
    let items = project_items_with_image_options(
        items,
        ItemProjection::Browse,
        q.fields.as_deref(),
        q.enable_images,
        q.enable_image_types.as_deref(),
        q.image_type_limit,
    );
    let total = items.len() as i32;
    Ok(json!({
        "Items": items,
        "TotalRecordCount": total
    }))
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct MultipartInfo {
    dir_key: String,
    base_key: String,
    base_name: String,
    part_number: i32,
}

fn multipart_info(path: &str) -> Option<MultipartInfo> {
    static PART_RE: OnceLock<regex::Regex> = OnceLock::new();
    #[expect(clippy::expect_used, reason = "constant multipart filename regex")]
    let re = PART_RE.get_or_init(|| {
        regex::Regex::new(
            r"(?i)(?:^|[ ._\-\[\(])(?P<label>part|pt|cd|disc|disk|dvd)[ ._\-]*(?P<num>\d+)[\]\)]?$",
        )
        .expect("multipart filename regex must compile")
    });
    let path = std::path::Path::new(path);
    let stem = path.file_stem()?.to_str()?;
    let captures = re.captures(stem)?;
    let matched = captures.get(0)?;
    let part_number = captures.name("num")?.as_str().parse::<i32>().ok()?;
    let base_name = stem[..matched.start()]
        .trim_matches(|ch: char| ch.is_whitespace() || matches!(ch, '.' | '_' | '-' | '[' | '('))
        .to_string();
    if base_name.is_empty() {
        return None;
    }
    let dir_key = path
        .parent()
        .map(|p| p.to_string_lossy().to_lowercase())
        .unwrap_or_default();
    Some(MultipartInfo {
        dir_key,
        base_key: normalize_multipart_key(&base_name),
        base_name,
        part_number,
    })
}

fn normalize_multipart_key(value: &str) -> String {
    value
        .to_lowercase()
        .chars()
        .filter(|ch| ch.is_alphanumeric())
        .collect()
}

fn user_id_from_query(auth: &AuthenticatedUser, requested: Option<&str>) -> AppResult<Uuid> {
    let user_id = parse_emby_query_user_id(requested)?.unwrap_or(auth.user_id);
    if !auth.is_admin && auth.user_id != user_id {
        return Err(crate::error::AppError::Forbidden(
            "Cannot access another user's items".into(),
        ));
    }
    Ok(user_id)
}

fn parse_browse_resource_id(id: &str, message: &str) -> AppResult<i64> {
    parse_media_id(id).ok_or_else(|| AppError::ValidationError(message.into()))
}

/// GET /Items/{id}/Similar — 相似内容推荐
pub async fn get_similar_items(
    state: Browse,
    auth: AuthenticatedUser,
    id: String,
    q: BrowseQuery,
) -> AppResult<Value> {
    let user_id = user_id_from_query(&auth, q.user_id.as_deref())?;
    let uid = match parse_media_id(&id) {
        Some(uid) => {
            if resolve_media_resource_kind_cached(&state.resources, uid).await?
                == Some(MediaResourceKind::Person)
            {
                return Ok(empty_items_value());
            }
            uid
        }
        None if id.contains("person-") => {
            return Ok(empty_items_value());
        }
        // Emby exposes people with stable numeric IDs. Its generic Similar
        // endpoint accepts those IDs and returns an empty result set rather
        // than treating them as malformed media-item IDs.
        None if find_person_record_for_user(state.catalog_access(), auth.user_id, &id)
            .await?
            .is_some() =>
        {
            return Ok(empty_items_value());
        }
        None => {
            return Err(crate::error::AppError::ValidationError(
                "Invalid item ID".into(),
            ));
        }
    };

    let access = UserAccessContext::load(state.catalog_access(), user_id).await?;
    let lite_source = access.tag_visibility_policy.is_none();
    let item = emby_db::repo::items::get_by_id_projected(&state.db, uid, lite_source)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("Item {uid} not found")))?;
    require_item_row_access_with_context(state.catalog_access(), &access, &item).await?;

    let limit = q.limit.unwrap_or(i64::MAX).max(0);
    let cache_key = if state.media_cache.has_store() {
        let payload = serde_json::to_vec(&json!({
            "SourceId": uid,
            "SourceType": &item.r#type,
            "Query": &q,
            "Libraries": crate::browse::hash_sorted_id_list(&access.visible_library_ids),
            "RatingLimit": access.parental_rating_limit,
            "TagPolicy": access.tag_visibility_policy.as_ref().map(|p| (p.inclusive, &p.tags)),
            "CanDownload": access.can_download,
        }))
        .map_err(|error| {
            AppError::InternalError(format!("Cannot encode similar-items cache key: {error}"))
        })?;
        format!(
            "similar-items:{user_id}:{}",
            hex::encode(sha2::Sha256::digest(payload))
        )
    } else {
        String::new()
    };
    let value = state
        .media_cache
        .get_or_compute_user_media_read_json::<_, _, AppError>(
            user_id,
            &cache_key,
            Duration::from_secs(30),
            || async {
                let options = q.list_options(ItemProjection::Browse, true);
                let rows = emby_db::repo::items::get_similar_items_projected(
                    &state.db,
                    uid,
                    &item.r#type,
                    &access.visible_library_ids,
                    access.parental_rating_limit,
                    access.policy_tags(),
                    access.policy_inclusive(),
                    limit,
                    options.can_use_lite_projection(),
                )
                .await?;
                let items = options
                    .finalize_rows(&state, rows, user_id, None, &access, None)
                    .await?;
                let total = items.len() as i32;
                Ok(json!({
                    "Items": items,
                    "TotalRecordCount": total
                }))
            },
        )
        .await?;
    Ok(value)
}

fn extract_tag_names(body: &serde_json::Value) -> Option<Vec<String>> {
    let tags = body
        .get("Tags")
        .or_else(|| body.get("tags"))
        .and_then(Value::as_array)?;
    let names = tags
        .iter()
        .filter_map(|v| {
            v.as_str().or_else(|| {
                v.get("Name")
                    .or_else(|| v.get("name"))
                    .and_then(Value::as_str)
            })
        })
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .collect();
    Some(names)
}

/// POST /Items/{id}/Tags/Add
pub async fn add_item_tags(
    state: Browse,
    auth: AuthenticatedUser,
    id: String,
    body: serde_json::Value,
) -> AppResult<()> {
    require_admin(&auth)?;
    let uid = parse_browse_resource_id(&id, "Invalid item ID")?;

    if let Some(new_tags) = extract_tag_names(&body) {
        // Merge with existing tags
        emby_db::repo::items::add_entity_tags_for_version(&state.db, uid, &new_tags).await?;
        state.media_cache.invalidate_media_read_cache().await;
    }
    Ok(())
}

/// POST /Items/{id}/Tags/Delete
pub async fn delete_item_tags(
    state: Browse,
    auth: AuthenticatedUser,
    id: String,
    body: serde_json::Value,
) -> AppResult<()> {
    require_admin(&auth)?;
    let uid = parse_browse_resource_id(&id, "Invalid item ID")?;

    if let Some(del_tags) = extract_tag_names(&body) {
        emby_db::repo::items::remove_entity_tags_for_version(&state.db, uid, &del_tags).await?;
        state.media_cache.invalidate_media_read_cache().await;
    }
    Ok(())
}

/// GET /Items/{id}/ThemeMedia — 主题媒体。
pub async fn get_theme_media(
    state: Browse,
    auth: AuthenticatedUser,
    id: String,
    q: BrowseQuery,
) -> AppResult<Value> {
    let _user_id = user_id_from_query(&auth, q.user_id.as_deref())?;
    let owner_id = theme_owner_id(&state, &id, q.inherit_from_parent.unwrap_or(false)).await?;
    Ok(empty_theme_media_result(owner_id))
}

/// GET /Items/{id}/ThemeVideos & /Items/{id}/ThemeSongs — 主题视频/音乐（video-only: empty result）
pub async fn get_theme_items(
    state: Browse,
    auth: AuthenticatedUser,
    id: String,
    q: BrowseQuery,
) -> AppResult<Value> {
    let _user_id = user_id_from_query(&auth, q.user_id.as_deref())?;
    let owner_id = theme_owner_id(&state, &id, q.inherit_from_parent.unwrap_or(false)).await?;
    Ok(json!({
        "Items": [],
        "TotalRecordCount": 0,
        "OwnerId": owner_id,
    }))
}

fn empty_theme_media_result(owner_id: i64) -> Value {
    json!({
        "ThemeVideosResult": {
            "OwnerId": owner_id,
            "Items": [],
            "TotalRecordCount": 0,
        },
        "ThemeSongsResult": {
            "OwnerId": owner_id,
            "Items": [],
            "TotalRecordCount": 0,
        },
        "SoundtrackSongsResult": {
            "OwnerId": 0,
            "Items": [],
            "TotalRecordCount": 0,
        },
    })
}

async fn theme_owner_id(state: &Browse, id: &str, inherit_from_parent: bool) -> AppResult<i64> {
    if !is_well_formed_media_id(id) {
        return Err(AppError::InvalidMediaId);
    }
    if inherit_from_parent {
        // The current reference falls back to its root theme owner when no
        // inherited theme media exists, rather than returning the immediate
        // Season or Series parent ID.
        return Ok(1);
    }
    if let Some(item_id) = parse_media_id(id)
        && let Some(item) =
            emby_db::repo::items::get_by_id_projected(&state.db, item_id, true).await?
    {
        return Ok(item.id);
    }
    // Emby uses its default theme owner for unknown numeric values rather
    // than reporting the missing resource.
    Ok(1)
}

fn stable_numeric_id(value: &str) -> i64 {
    let digits: String = value.chars().filter(|ch| ch.is_ascii_digit()).collect();
    if let Ok(parsed) = digits.parse::<i64>() {
        return parsed.max(1);
    }
    let mut hash = 0xcbf29ce484222325u64;
    for byte in value.as_bytes() {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    (hash % 2_147_483_647) as i64
}

#[cfg(test)]
mod tests;
