//! Item listing, search hints, counts, prefixes, Latest, Resume, item detail, and misc item reads.

pub(in crate::browse::items) use crate::browse::params::*;
mod filters;
pub(in crate::browse::items) use filters::*;
mod detail;
pub use detail::*;
mod latest;
pub use latest::*;
mod resume;
pub use resume::*;

use crate::error::{AppError, AppResult};
use emby_core::state::MediaResourceKind;
use emby_db::repo::items::ItemQuery;
use emby_dto::{base_item::BaseItemDto, query::ItemCounts};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::Digest;

use uuid::Uuid;

use super::hierarchy::{
    BoxSetBrowseFilters, BoxSetParentScope, ItemListOptions, aggregate_root_item_value,
    collection_child_items, collection_detail_item, collection_type_is_allowed,
    is_box_set_only_request, is_playlist_only_request, is_root_items_request,
    is_user_root_items_request, library_detail_item, requested_item_positions_with_virtual_entries,
    requested_page, root_items_response, selected_system_root_items, user_root_item_value,
    visible_collection_count,
};
use super::people::apply_person_filters;
use super::projection::{
    ItemProjection, project_item_dto_with_image_options, project_items_with_image_options,
};
use crate::authentication::AuthenticatedUser;
use crate::browse::Browse;
use crate::browse::access::{
    UserAccessContext, authorized_item_path_user_id, parse_emby_query_user_id, require_admin,
    require_item_access, visible_library_ids,
};
use crate::browse::parent::{
    ResolvedParent, apply_parent_or_library_filter_detailed, resolve_box_set_parent_scope,
    resolve_boxsets_library_parent, root_browse_mode,
};
use crate::browse::people_context;
use crate::resource_ids::{
    NONEXISTENT_MEDIA_ID, is_well_formed_media_id, parse_media_id, parse_optional_parent_id,
    resolve_media_resource_kind_cached,
};
use emby_catalog::SearchSortFlags;
use emby_catalog::feeds::{ResumePage, latest_item_types, resume_item_page};
use emby_catalog::user_data::attach_user_data;
use emby_catalog::{
    item_dto::stable_numeric_id,
    people::{
        allows_virtual_people, excluded_person_ids, find_person_item_dto_for_user,
        person_record_from_stored, person_record_to_dto, virtual_people_page,
    },
};
#[derive(Deserialize, Serialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub struct ItemsQuery {
    #[serde(alias = "userId", alias = "userid", alias = "UserID")]
    pub(super) user_id: Option<String>,
    #[serde(alias = "parentId", alias = "parentid", alias = "ParentID")]
    pub(super) parent_id: Option<String>,
    #[serde(alias = "includeItemTypes", alias = "includeitemtypes")]
    pub(super) include_item_types: Option<String>,
    #[serde(alias = "excludeItemTypes", alias = "excludeitemtypes")]
    pub(super) exclude_item_types: Option<String>,
    #[serde(alias = "recursive")]
    pub(super) recursive: Option<bool>,
    #[serde(alias = "sortBy", alias = "sortby")]
    pub(super) sort_by: Option<String>,
    #[serde(alias = "sortOrder", alias = "sortorder")]
    pub(super) sort_order: Option<String>,
    #[serde(alias = "startIndex", alias = "startindex")]
    #[serde(deserialize_with = "emby_dto::paging::empty_i64_as_none")]
    pub(super) start_index: Option<i64>,
    #[serde(alias = "limit")]
    #[serde(deserialize_with = "emby_dto::paging::empty_i64_as_none")]
    pub(super) limit: Option<i64>,
    #[serde(alias = "filters")]
    pub(super) filters: Option<String>,
    #[serde(alias = "searchTerm", alias = "searchterm")]
    pub(super) search_term: Option<String>,
    #[serde(alias = "fields")]
    pub(super) fields: Option<String>,
    #[serde(alias = "enableImages", alias = "enableimages")]
    pub(super) enable_images: Option<bool>,
    #[serde(alias = "enableImageTypes", alias = "enableimagetypes")]
    pub(super) enable_image_types: Option<String>,
    #[serde(alias = "imageTypeLimit", alias = "imagetypelimit")]
    #[serde(deserialize_with = "emby_dto::paging::empty_i32_as_none")]
    pub(super) image_type_limit: Option<i32>,
    #[serde(alias = "enableUserData", alias = "enableuserdata")]
    pub(super) enable_user_data: Option<bool>,
    #[serde(alias = "enableTotalRecordCount", alias = "enabletotalrecordcount")]
    pub(super) enable_total_record_count: Option<bool>,
    #[serde(rename = "Ids", alias = "ids", alias = "IDs")]
    pub(super) ids: Option<String>,
    #[serde(alias = "excludeItemIds", alias = "excludeitemids")]
    pub(super) exclude_item_ids: Option<String>,
    #[serde(rename = "ListItemIds", alias = "listItemIds", alias = "list_item_ids")]
    pub(super) list_item_ids: Option<String>,
    #[serde(alias = "mediaTypes", alias = "mediatypes")]
    pub(super) media_types: Option<String>,
    #[serde(alias = "nameStartsWith", alias = "namestartswith")]
    pub(super) name_starts_with: Option<String>,
    #[serde(alias = "nameStartsWithOrGreater", alias = "namestartswithorgreater")]
    pub(super) name_starts_with_or_greater: Option<String>,
    #[serde(alias = "nameLessThan", alias = "namelessthan")]
    pub(super) name_less_than: Option<String>,
    #[serde(alias = "minPremiereDate", alias = "minpremieredate")]
    pub(super) min_premiere_date: Option<String>,
    #[serde(alias = "maxPremiereDate", alias = "maxpremieredate")]
    pub(super) max_premiere_date: Option<String>,
    #[serde(alias = "parentIndexNumber", alias = "parentindexnumber")]
    #[serde(deserialize_with = "emby_dto::paging::empty_i32_as_none")]
    pub(super) parent_index_number: Option<i32>,
    #[serde(alias = "minCommunityRating", alias = "mincommunityrating")]
    pub(super) min_community_rating: Option<f32>,
    #[serde(alias = "officialRatings", alias = "officialratings")]
    pub(super) official_ratings: Option<String>,
    #[serde(alias = "videoCodecs", alias = "videocodecs")]
    pub(super) video_codecs: Option<String>,
    #[serde(alias = "audioCodecs", alias = "audiocodecs")]
    pub(super) audio_codecs: Option<String>,
    #[serde(alias = "subtitleCodecs", alias = "subtitlecodecs")]
    pub(super) subtitle_codecs: Option<String>,
    #[serde(alias = "containers")]
    pub(super) containers: Option<String>,
    #[serde(alias = "isPlayed", alias = "isplayed")]
    pub(super) is_played: Option<bool>,
    #[serde(alias = "isFavorite", alias = "isfavorite")]
    pub(super) is_favorite: Option<bool>,
    #[serde(alias = "isResumable", alias = "isresumable")]
    pub(super) is_resumable: Option<bool>,
    #[serde(alias = "isFolder", alias = "isfolder")]
    pub(super) is_folder: Option<bool>,
    #[serde(alias = "hasThemeSong", alias = "hasthemesong")]
    pub(super) has_theme_song: Option<bool>,
    #[serde(alias = "hasThemeVideo", alias = "hasthemevideo")]
    pub(super) has_theme_video: Option<bool>,
    #[serde(alias = "hasSpecialFeature", alias = "hasspecialfeature")]
    pub(super) has_special_feature: Option<bool>,
    #[serde(alias = "hasTrailer", alias = "hastrailer")]
    pub(super) has_trailer: Option<bool>,
    #[serde(alias = "isMovie", alias = "ismovie")]
    pub(super) is_movie: Option<bool>,
    #[serde(alias = "isSeries", alias = "isseries")]
    pub(super) is_series: Option<bool>,
    #[serde(alias = "isNews", alias = "isnews")]
    pub(super) is_news: Option<bool>,
    #[serde(alias = "isKids", alias = "iskids")]
    pub(super) is_kids: Option<bool>,
    #[serde(alias = "isSports", alias = "issports")]
    pub(super) is_sports: Option<bool>,
    #[serde(alias = "isNew", alias = "isnew")]
    pub(super) is_new: Option<bool>,
    #[serde(alias = "isPremiere", alias = "ispremiere")]
    pub(super) is_premiere: Option<bool>,
    #[serde(alias = "isNewOrPremiere", alias = "isneworpremiere")]
    pub(super) is_new_or_premiere: Option<bool>,
    #[serde(alias = "isRepeat", alias = "isrepeat")]
    pub(super) is_repeat: Option<bool>,
    #[serde(rename = "Is3D", alias = "is3D", alias = "is3d")]
    pub(super) is_3d: Option<bool>,
    #[serde(rename = "IsHD", alias = "isHd", alias = "ishd")]
    pub(super) is_hd: Option<bool>,
    #[serde(rename = "Is4K", alias = "is4K", alias = "is4k")]
    pub(super) is_4k: Option<bool>,
    #[serde(alias = "isLocked", alias = "islocked")]
    pub(super) is_locked: Option<bool>,
    #[serde(alias = "hasSubtitles", alias = "hassubtitles")]
    pub(super) has_subtitles: Option<bool>,
    #[serde(alias = "anyProviderIdEquals", alias = "anyprovideridequals")]
    pub(super) any_provider_id_equals: Option<String>,
    #[serde(alias = "years")]
    pub(super) years: Option<String>,
    #[serde(alias = "hasTmdbId", alias = "hastmdbid")]
    pub(super) has_tmdb_id: Option<bool>,
    #[serde(alias = "hasTvdbId", alias = "hastvdbid")]
    pub(super) has_tvdb_id: Option<bool>,
    #[serde(alias = "hasImdbId", alias = "hasimdbid")]
    pub(super) has_imdb_id: Option<bool>,
    #[serde(alias = "hasOverview", alias = "hasoverview")]
    pub(super) has_overview: Option<bool>,
    #[serde(alias = "hasOfficialRating", alias = "hasofficialrating")]
    pub(super) has_official_rating: Option<bool>,
    #[serde(alias = "hasParentalRating", alias = "hasparentalrating")]
    pub(super) has_parental_rating: Option<bool>,
    #[serde(alias = "isSpecialSeason", alias = "isspecialseason")]
    pub(super) is_special_season: Option<bool>,
    #[serde(alias = "isUnaired", alias = "isunaired")]
    pub(super) is_unaired: Option<bool>,
    #[serde(alias = "libraryId", alias = "libraryid", alias = "LibraryID")]
    pub(super) library_id: Option<String>,
    #[serde(alias = "personIds", alias = "personids", alias = "PersonIDs")]
    pub(super) person_ids: Option<String>,
    #[serde(alias = "Person", alias = "person", alias = "persons")]
    pub(super) persons: Option<String>,
    #[serde(alias = "personTypes", alias = "persontypes")]
    pub(super) person_types: Option<String>,
    #[serde(alias = "Genres", alias = "genres")]
    pub(super) genres: Option<String>,
    #[serde(alias = "genreIds", alias = "genreids")]
    pub(super) genre_ids: Option<String>,
    #[serde(alias = "Studios", alias = "studios")]
    pub(super) studios: Option<String>,
    #[serde(alias = "studioIds", alias = "studioids")]
    pub(super) studio_ids: Option<String>,
    #[serde(alias = "tags")]
    pub(super) tags: Option<String>,
    #[serde(alias = "excludeTags", alias = "excludetags")]
    pub(super) exclude_tags: Option<String>,
}

impl ItemsQuery {
    pub(super) fn normalized_search_term(&self) -> Option<&str> {
        self.search_term
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }

    fn list_options(&self, browse: ItemProjection) -> ItemListOptions<'_> {
        ItemListOptions {
            projection: if self.normalized_search_term().is_some() {
                ItemProjection::Search
            } else {
                browse
            },
            fields: self.fields.as_deref(),
            enable_images: self.enable_images,
            enable_image_types: self.enable_image_types.as_deref(),
            image_type_limit: self.image_type_limit,
            enable_user_data: self.enable_user_data,
            include_tv_counts: true,
        }
    }

    fn project_people(&self, people: Vec<BaseItemDto>, global: bool) -> Vec<Value> {
        let by_date = global
            && emby_db::repo::SortSpec::parse(self.sort_by.as_deref(), self.sort_order.as_deref())
                .is_primary_date_created();
        project_items_with_image_options(
            people,
            if by_date {
                ItemProjection::PersonByDate
            } else {
                ItemProjection::Person
            },
            self.fields.as_deref(),
            self.enable_images,
            self.enable_image_types.as_deref(),
            self.image_type_limit,
        )
    }

    fn person_fields(&self, skip_total_count: bool) -> emby_db::repo::people::PersonListFields {
        let primary = crate::browse::image_requested(
            self.enable_images,
            self.enable_image_types.as_deref(),
            self.image_type_limit,
            "Primary",
        );
        crate::browse::person_list_fields(self.fields.as_deref(), primary, skip_total_count)
    }

    fn paged_items(&self, items: Vec<Value>, total: i32) -> Value {
        paged_items_value(
            items,
            total,
            self.start_index,
            self.limit,
            self.enable_total_record_count,
        )
    }
}

pub(super) fn total_record_count(query: &ItemsQuery, total: i32) -> i32 {
    if query.enable_total_record_count == Some(false) {
        0
    } else {
        total
    }
}

pub(super) fn paged_total_record_count(
    query: &ItemsQuery,
    total: i32,
    returned_items: usize,
) -> i32 {
    emby_dto::paging::emby_paged_total_record_count(
        query.enable_total_record_count,
        query.start_index,
        query.limit,
        total,
        returned_items,
    )
}

pub(super) fn root_total_record_count(
    query: &ItemsQuery,
    total: i32,
    returned_items: usize,
    is_user_context: bool,
) -> i32 {
    // Emby's Folder-shaped global/aggregate roots use the normal empty-page
    // rule. CollectionFolder-shaped user roots retain their total even when
    // StartIndex is past the final library.
    if is_user_context {
        total_record_count(query, total)
    } else {
        paged_total_record_count(query, total, returned_items)
    }
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub struct ItemCountsQuery {
    #[serde(alias = "userId", alias = "userid", alias = "UserID")]
    pub(super) user_id: Option<String>,
    #[serde(alias = "isFavorite", alias = "isfavorite")]
    pub(super) is_favorite: Option<bool>,
}

#[derive(Clone, Copy)]
struct ItemsQueryContext {
    visibility_user_id: Uuid,
    requested_user_id: Option<Uuid>,
    is_user_scoped: bool,
    actor_is_admin: bool,
    admin_collection_bypass: bool,
}

async fn playlist_parent_allowed(
    state: &Browse,
    parent: &ResolvedParent<'_>,
    viewer_user_id: Uuid,
) -> AppResult<bool> {
    let Some(raw) = parent.raw().map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(true);
    };
    if matches!(raw, "0" | "1" | "2") {
        return Ok(true);
    }
    if raw == "3" {
        return Ok(false);
    }
    let Some(parent_id) = parse_optional_parent_id(Some(raw))? else {
        return Ok(true);
    };
    if parent_id == NONEXISTENT_MEDIA_ID {
        return Ok(false);
    }
    let Some((lib, _)) = parent.library(state).await? else {
        return Ok(false);
    };
    if !lib.r#type.eq_ignore_ascii_case("playlists") {
        return Ok(false);
    }
    let visible = visible_library_ids(state.catalog_access(), viewer_user_id).await?;
    Ok(visible.contains(&lib.id))
}

fn playlist_filters_exclude_all(q: &ItemsQuery, meta: &ItemQuery) -> bool {
    meta.force_empty
        || requested_is_folder(q) == Some(false)
        || requested_is_favorite(q) == Some(true)
        || played_filter(q.is_played, q.filters.as_deref()) == Some(true)
        || resumable_filter(q.is_resumable, q.filters.as_deref()) == Some(true)
        || meta
            .production_years
            .as_ref()
            .is_some_and(|years| !years.is_empty())
        || meta.min_community_rating.is_some()
        || meta.min_premiere_date.is_some()
        || meta.max_premiere_date.is_some()
        || meta.official_ratings.is_some()
        || meta.any_provider_id_equals.is_some()
        || meta
            .provider_id_presence
            .iter()
            .any(|(_, expected)| *expected)
        || meta.has_overview == Some(true)
        || meta.has_official_rating == Some(true)
        || meta.has_parental_rating == Some(true)
        || meta.is_special_season.is_some()
        || meta.is_unaired.is_some()
        || meta.is_hd.is_some()
        || meta.is_4k.is_some()
        || meta.is_locked == Some(true)
        || meta.has_subtitles == Some(true)
        || meta.parent_index_number.is_some()
        || meta.video_codecs.is_some()
        || meta.audio_codecs.is_some()
        || meta.subtitle_codecs.is_some()
        || meta.containers.is_some()
        || !csv_values(q.person_ids.as_deref()).is_empty()
        || !csv_values(q.persons.as_deref()).is_empty()
        || !csv_or_pipe_values(q.genres.as_deref()).is_empty()
        || !csv_or_pipe_values(q.genre_ids.as_deref()).is_empty()
        || !csv_or_pipe_values(q.studios.as_deref()).is_empty()
        || !csv_or_pipe_values(q.studio_ids.as_deref()).is_empty()
        || !csv_tag_values(q.tags.as_deref()).is_empty()
}

fn playlist_sort_key(name: &str, enable_pinyin_sort: bool) -> String {
    if enable_pinyin_sort {
        let key = emby_core::chinese::pinyin_sort_key(name, None);
        if key.is_empty() {
            name.to_lowercase()
        } else {
            key
        }
    } else {
        name.to_lowercase()
    }
}

fn playlist_name_matches_bounds(name: &str, q: &ItemsQuery, enable_pinyin_sort: bool) -> bool {
    let sort_key = playlist_sort_key(name, enable_pinyin_sort);
    if let Some(prefix) = q
        .name_starts_with
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let matched = if enable_pinyin_sort && prefix == "#" {
            !sort_key
                .chars()
                .next()
                .is_some_and(|ch| ch.is_ascii_alphabetic())
        } else {
            sort_key.starts_with(&prefix.to_lowercase())
        };
        if !matched {
            return false;
        }
    }
    if let Some(bound) = q
        .name_starts_with_or_greater
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        && sort_key < playlist_sort_key(bound, enable_pinyin_sort)
    {
        return false;
    }
    if let Some(bound) = q
        .name_less_than
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        && sort_key >= playlist_sort_key(bound, enable_pinyin_sort)
    {
        return false;
    }
    true
}

fn playlist_has_name_bounds(q: &ItemsQuery) -> bool {
    [
        q.name_starts_with.as_deref(),
        q.name_starts_with_or_greater.as_deref(),
        q.name_less_than.as_deref(),
    ]
    .into_iter()
    .flatten()
    .any(|v| !v.trim().is_empty())
}

async fn filter_playlists_by_list_item_ids(
    state: &Browse,
    viewer_user_id: Uuid,
    list_item_ids: &[i64],
    rows: Vec<emby_db::repo::playlists::PlaylistFolder>,
) -> AppResult<(
    Vec<emby_db::repo::playlists::PlaylistFolder>,
    Option<UserAccessContext>,
)> {
    if list_item_ids.is_empty() || rows.is_empty() {
        return Ok((rows, None));
    }
    let access = UserAccessContext::load(state.catalog_access(), viewer_user_id).await?;
    let authorized_versions: Vec<i64> = emby_db::repo::items::visible_version_ids(
        &state.db,
        list_item_ids,
        &access.visible_library_ids,
        access.visibility_policy(),
    )
    .await?
    .into_iter()
    .collect();
    if authorized_versions.is_empty() {
        return Ok((Vec::new(), Some(access)));
    }
    let mut matched = Vec::with_capacity(rows.len());
    for row in rows {
        if emby_db::repo::playlists::contains_any_version(
            &state.db,
            row.id,
            authorized_versions.clone(),
        )
        .await?
        {
            matched.push(row);
        }
    }
    Ok((matched, Some(access)))
}

async fn project_playlist_folders(
    state: &Browse,
    ctx: ItemsQueryContext,
    q: &ItemsQuery,
    rows: Vec<emby_db::repo::playlists::PlaylistFolder>,
    access_cache: Option<UserAccessContext>,
) -> AppResult<Vec<Value>> {
    let has_user_context = ctx.is_user_scoped || ctx.requested_user_id.is_some();
    let include_user_data = has_user_context && q.enable_user_data != Some(false);
    let include_child_count =
        emby_catalog::projection::requested_fields(q.fields.as_deref()).contains("childcount");
    let access = if include_child_count && !rows.is_empty() {
        match access_cache {
            Some(access) => Some(access),
            None => {
                Some(UserAccessContext::load(state.catalog_access(), ctx.visibility_user_id).await?)
            }
        }
    } else {
        None
    };
    let projection = if q.normalized_search_term().is_some() {
        ItemProjection::Search
    } else if ctx.is_user_scoped {
        ItemProjection::Browse
    } else {
        ItemProjection::GlobalBrowse
    };
    let mut project = emby_catalog::projection::item_projector(
        projection,
        q.fields.as_deref(),
        q.enable_images,
        q.enable_image_types.as_deref(),
        q.image_type_limit,
    );
    let mut items = Vec::with_capacity(rows.len());
    for row in rows {
        let child_count = if let Some(ref access) = access {
            let count = emby_db::repo::playlists::get_visible_item_count_with_policy(
                &state.db,
                row.id,
                &access.visible_library_ids,
                access.visibility_policy(),
            )
            .await?;
            Some(i32::try_from(count).unwrap_or(i32::MAX))
        } else {
            None
        };
        let mut dto = BaseItemDto {
            id: Some(row.id.to_string()),
            name: Some(row.name.clone()),
            server_id: Some(state.server_id.clone()),
            etag: Some(emby_catalog::presentation::stable_tag(&format!(
                "playlist:{}:{}:{}",
                row.id, row.date_modified, row.name
            ))),
            date_created: Some(emby_catalog::presentation::emby_date(row.created_at)),
            date_modified: Some(emby_catalog::presentation::emby_date(row.date_modified)),
            sort_name: Some(row.name.clone()),
            forced_sort_name: Some(row.name),
            child_count,
            can_delete: Some(true),
            can_download: Some(false),
            supports_sync: Some(true),
            display_preferences_id: Some(row.id.to_string()),
            presentation_unique_key: Some(row.id.to_string()),
            item_type: Some("Playlist".into()),
            is_folder: Some(true),
            ..Default::default()
        };
        if include_user_data {
            dto.user_data = Some(emby_catalog::user_data::default_user_data_with_favorite(
                false,
            ));
        }
        items.push(project(dto));
    }
    Ok(items)
}

async fn execute_playlist_items_query(
    state: &Browse,
    ctx: ItemsQueryContext,
    parent: &ResolvedParent<'_>,
    q: &ItemsQuery,
    requested_item_ids: &RequestedItemIds,
    exclude_tokens: &[String],
) -> AppResult<Value> {
    let (_, exclude_types, force_empty) = item_type_filters(
        q.include_item_types.as_deref(),
        q.exclude_item_types.as_deref(),
        q.media_types.as_deref(),
    );
    let mut meta = ItemQuery::default();
    apply_metadata_item_filters(q, &mut meta)?;
    let list_item_ids = csv_media_ids(q.list_item_ids.as_deref())?;
    if force_empty
        || exclude_types.iter().any(|t| t == "Playlist")
        || playlist_filters_exclude_all(q, &meta)
        || !playlist_parent_allowed(state, parent, ctx.visibility_user_id).await?
    {
        return Ok(empty_items_value());
    }

    let flags = state.search_sort_flags().await;
    let has_post_filters = playlist_has_name_bounds(q) || !list_item_ids.is_empty();
    let (mut rows, mut total) = emby_catalog::playlists::folders(
        &state.db,
        flags,
        emby_catalog::playlists::FolderQuery {
            owner_user_id: ctx.visibility_user_id,
            start_index: if has_post_filters {
                0
            } else {
                q.start_index.unwrap_or(0)
            },
            limit: if has_post_filters { None } else { q.limit },
            requested_ids: &requested_item_ids.resources,
            restrict_to_requested_ids: !requested_item_ids.entries.is_empty(),
            excluded_tokens: exclude_tokens,
            search_term: q.normalized_search_term(),
            sort_by: q.sort_by.as_deref(),
            sort_order: q.sort_order.as_deref(),
            is_folder: requested_is_folder(q),
        },
    )
    .await?;

    let mut access_cache = None;
    if has_post_filters {
        if playlist_has_name_bounds(q) {
            rows.retain(|row| playlist_name_matches_bounds(&row.name, q, flags.enable_pinyin_sort));
        }
        let (filtered, loaded_access) =
            filter_playlists_by_list_item_ids(state, ctx.visibility_user_id, &list_item_ids, rows)
                .await?;
        access_cache = loaded_access;
        total = i32::try_from(filtered.len()).unwrap_or(i32::MAX);
        let start = q.start_index.unwrap_or(0).max(0) as usize;
        let take = q.limit.unwrap_or(i64::MAX).max(0) as usize;
        rows = filtered.into_iter().skip(start).take(take).collect();
    }

    let items = project_playlist_folders(state, ctx, q, rows, access_cache).await?;
    Ok(q.paged_items(items, total))
}

async fn try_execute_box_set_items_query(
    state: &Browse,
    ctx: ItemsQueryContext,
    parent: &ResolvedParent<'_>,
    q: &ItemsQuery,
    requested_item_ids: &RequestedItemIds,
    exclude_tokens: &[String],
) -> AppResult<Option<Value>> {
    let has_user_context = ctx.is_user_scoped || ctx.requested_user_id.is_some();
    let requested_ids = requested_item_ids.resources.as_slice();
    let parent_is_boxsets =
        resolve_boxsets_library_parent(state, parent, ctx.visibility_user_id).await?;
    let is_boxset_only = is_box_set_only_request(q);
    if parent_is_boxsets.is_none() && !is_boxset_only {
        return Ok(None);
    }
    if parent_is_boxsets == Some(false) {
        return Ok(Some(empty_items_value()));
    }
    let has_explicit_media_types = q
        .media_types
        .as_deref()
        .is_some_and(|mt| !mt.trim().is_empty());
    let (include_types, exclude_types, force_empty) = item_type_filters(
        q.include_item_types.as_deref(),
        q.exclude_item_types.as_deref(),
        q.media_types.as_deref(),
    );
    // Real Emby ignores generic `IncludeItemTypes=Movie` / `Movie,Series`
    // filters when browsing the dedicated `CollectionType == "boxsets"` user
    // view library (verified against Emby 4.10.3.0), while still honoring
    // `ExcludeItemTypes=BoxSet`, `MediaTypes=Video`, and `IsFolder=false`.
    let include_allows_boxset = parent_is_boxsets == Some(true)
        || include_types.is_empty()
        || include_types.iter().any(|t| t == "BoxSet");
    let boxset_allowed = !force_empty
        && !has_explicit_media_types
        && include_allows_boxset
        && !exclude_types.iter().any(|t| t == "BoxSet");
    if !boxset_allowed || (!requested_item_ids.entries.is_empty() && requested_ids.is_empty()) {
        return Ok(Some(empty_items_value()));
    }
    let (scoped_library_ids, scoped_entity_ids) = if parent_is_boxsets == Some(true) {
        (None, None)
    } else {
        match resolve_box_set_parent_scope(state, parent, ctx.visibility_user_id).await? {
            BoxSetParentScope::AllVisible => (None, None),
            BoxSetParentScope::Libraries(ids) => (Some(ids), None),
            BoxSetParentScope::VirtualLibrary {
                library_ids,
                entity_ids,
            } => {
                if entity_ids.is_empty() {
                    return Ok(Some(empty_items_value()));
                }
                (Some(library_ids), Some(entity_ids))
            }
            BoxSetParentScope::Empty => return Ok(Some(empty_items_value())),
        }
    };
    let filters = BoxSetBrowseFilters {
        is_folder: requested_is_folder(q),
        exclude_tokens,
        name_starts_with: q.name_starts_with.as_deref(),
        name_starts_with_or_greater: q.name_starts_with_or_greater.as_deref(),
        name_less_than: q.name_less_than.as_deref(),
        scope_library_ids: scoped_library_ids.as_deref(),
        scope_entity_ids: scoped_entity_ids.as_deref(),
    };
    let (items, total) = emby_catalog::collections::browse(
        state.catalog_access(),
        &state.server_id,
        state.search_sort_flags().await,
        emby_catalog::collections::CollectionQuery {
            viewer_user_id: ctx.visibility_user_id,
            actor_is_admin: ctx.actor_is_admin,
            bypass_user_scope: ctx.admin_collection_bypass,
            include_user_data: has_user_context && q.enable_user_data != Some(false),
            is_favorite: requested_is_favorite(q),
            start_index: q.start_index.unwrap_or(0),
            limit: q.limit,
            list_item_ids: &csv_media_ids(q.list_item_ids.as_deref())?,
            collection_ids: requested_ids,
            extra: &filters,
            search_term: q.normalized_search_term(),
            sort_by: q.sort_by.as_deref(),
            sort_order: q.sort_order.as_deref(),
            projection: ItemProjection::Browse,
            fields: q.fields.as_deref(),
            enable_images: q.enable_images,
            enable_image_types: q.enable_image_types.as_deref(),
            image_type_limit: q.image_type_limit,
        },
    )
    .await?;
    Ok(Some(q.paged_items(items, total)))
}

#[expect(
    clippy::cognitive_complexity,
    reason = "subproject-3: decompose into emby-app"
)]
async fn execute_items_query(
    state: &Browse,
    ctx: ItemsQueryContext,
    parent: &ResolvedParent<'_>,
    q: &ItemsQuery,
) -> AppResult<Value> {
    let pool = &state.db;
    let recursive = q.recursive.unwrap_or(false);
    let has_user_context = ctx.is_user_scoped || ctx.requested_user_id.is_some();
    let root_mode = root_browse_mode(state, parent).await?;
    if let Some(root_mode) = root_mode.filter(|_| {
        if has_user_context {
            is_user_root_items_request(q, recursive)
        } else {
            is_root_items_request(q, recursive)
        }
    }) {
        return root_items_response(
            state,
            ctx.visibility_user_id,
            has_user_context,
            root_mode,
            q,
        )
        .await;
    }
    let parent_collection = parent.collection(state).await?;
    let requested_item_ids = parse_requested_item_ids(q.ids.as_deref())?;
    let requested_ids = requested_item_ids.resources.clone();
    let exclude_tokens = csv_values(q.exclude_item_ids.as_deref());
    if parent_collection.is_none() && is_playlist_only_request(q) {
        return execute_playlist_items_query(
            state,
            ctx,
            parent,
            q,
            &requested_item_ids,
            &exclude_tokens,
        )
        .await;
    }
    if parent_collection.is_none()
        && let Some(box_sets) = try_execute_box_set_items_query(
            state,
            ctx,
            parent,
            q,
            &requested_item_ids,
            &exclude_tokens,
        )
        .await?
    {
        return Ok(box_sets);
    }
    let sort_by = q.sort_by.clone();
    let sort_order = q.sort_order.clone();
    let start_index = q.start_index.unwrap_or(0);
    let limit = q.limit;
    // Media versions, people and collections share the public ID sequence.
    // No other resource can match a version lookup for the same ID.
    let query_requested_ids = (!requested_item_ids.entries.is_empty()).then(|| {
        if requested_ids.is_empty() {
            vec![NONEXISTENT_MEDIA_ID]
        } else {
            requested_ids.clone()
        }
    });
    let flags = state.search_sort_flags().await;
    let SearchSortFlags {
        enable_chinese_search,
        enable_pinyin_sort,
    } = flags;
    let is_favorite = requested_is_favorite(q);
    let is_played = played_filter(q.is_played, q.filters.as_deref());
    let is_resumable = resumable_filter(q.is_resumable, q.filters.as_deref());
    let mut query = ItemQuery {
        sort_by: sort_by.clone(),
        sort_order: sort_order.clone(),
        start_index,
        limit,
        skip_total_count: q.enable_total_record_count == Some(false),
        // Generic /Items stays physical unless evaluated in a user browse context.
        collapse_media_versions: has_user_context,
        is_folder: requested_is_folder(q),
        has_subtitles: q.has_subtitles,
        name_contains: q.normalized_search_term().map(str::to_owned),
        enable_chinese_search,
        enable_pinyin_sort,
        is_played,
        is_favorite,
        is_resumable,
        ids: query_requested_ids,
        order_by_ids: true,
        ..Default::default()
    };
    apply_metadata_item_filters(q, &mut query)?;

    let access = UserAccessContext::load(state.catalog_access(), ctx.visibility_user_id).await?;
    access.apply_to_item_query(&mut query);

    if ctx.is_user_scoped {
        query.user_id = Some(ctx.visibility_user_id);
    } else if ctx.requested_user_id.is_some() {
        query.user_id = ctx.requested_user_id;
    } else if is_played.is_some() || is_favorite.is_some() || is_resumable.is_some() {
        query.user_id = Some(ctx.visibility_user_id);
    }

    let parent_virtual_library = if parent_collection.is_none() {
        apply_parent_or_library_filter_detailed(state, &mut query, parent, recursive)
            .await?
            .and_then(|(lib, config)| config.map(|config| (lib, config)))
    } else {
        None
    };
    apply_shared_items_query_filters(state, q, &mut query, &access).await?;
    if let Some((vlib, vcfg)) = parent_virtual_library {
        if vcfg.mode == emby_core::virtual_library::VirtualLibraryMode::ExternalList {
            if query.force_empty {
                return Ok(empty_items_value());
            }
            let (filters, force_empty) = external_list_filters_from_items_query(q, &query)?;
            if force_empty {
                return Ok(empty_items_value());
            }
            let (items, total) = crate::browse::charts::evaluate_external_list_for_library(
                state,
                vlib.id,
                vcfg.external_list_id,
                &access,
                ctx.visibility_user_id,
                &filters,
                q.list_options(ItemProjection::Browse),
            )
            .await?;
            return Ok(q.paged_items(items, total));
        }
        let has_explicit_client_sort = q.sort_by.as_deref().is_some_and(|s| !s.trim().is_empty());
        emby_catalog::virtual_libraries::apply_virtual_library_to_item_query(
            pool,
            vlib,
            vcfg,
            &access,
            Some(ctx.visibility_user_id),
            &mut query,
            has_explicit_client_sort,
        )
        .await?;
    }
    if let Some(collection) = parent_collection {
        let (items, total) = collection_child_items(
            state,
            &collection,
            &access,
            ctx.visibility_user_id,
            ctx.admin_collection_bypass,
            q,
            query,
        )
        .await?;
        return Ok(q.paged_items(items, total));
    }

    let only_people = query.item_type.as_deref() == Some("Person") && query.item_types.is_none();
    let allow_people = parent_virtual_library.is_none() && allows_virtual_people(&query);
    if only_people && !allow_people {
        return Ok(empty_items_value());
    }
    let include_people = allow_people
        && !ctx.is_user_scoped
        && q.parent_id.is_none()
        && q.library_id.is_none()
        && q.ids.is_none();
    if only_people
        && (include_people
            || !requested_ids.is_empty()
            || (ctx.is_user_scoped
                && recursive
                && q.parent_id.is_none()
                && q.ids.is_none()
                && q.list_item_ids.is_none()))
    {
        let (items, total) = person_items(
            state,
            ctx.visibility_user_id,
            q,
            query,
            &exclude_tokens,
            include_people,
        )
        .await?;
        return Ok(q.paged_items(items, total as i32));
    }
    let mut roots = if !ctx.is_user_scoped && requested_item_ids.has_system_roots() {
        selected_system_root_items(state, &requested_item_ids.entries, q)
    } else {
        Vec::new()
    };
    let mut person_ids = if allow_people && !ctx.is_user_scoped && !requested_ids.is_empty() {
        let mut people = query.clone();
        people.user_id.get_or_insert(ctx.visibility_user_id);
        people.exclude_ids = Some(excluded_person_ids(&exclude_tokens));
        emby_db::repo::people::requested_person_ids(pool, &people, access.visibility_policy())
            .await?
    } else {
        Vec::new()
    };
    let has_explicit_media_types = q
        .media_types
        .as_deref()
        .is_some_and(|mt| !mt.trim().is_empty());
    let mixed_box_set_scope = if !requested_ids.is_empty()
        && !query.force_empty
        && !has_explicit_media_types
        && collection_type_is_allowed(q)
        && requested_is_folder(q) != Some(false)
    {
        match resolve_box_set_parent_scope(state, parent, ctx.visibility_user_id).await? {
            BoxSetParentScope::AllVisible => Some((None, None)),
            BoxSetParentScope::Libraries(ids) => Some((Some(ids), None)),
            BoxSetParentScope::VirtualLibrary {
                library_ids,
                entity_ids,
            } => (!entity_ids.is_empty()).then_some((Some(library_ids), Some(entity_ids))),
            BoxSetParentScope::Empty => None,
        }
    } else {
        None
    };
    let has_mixed_box_set_scope = mixed_box_set_scope.is_some();
    let (mixed_scope_libs, mixed_scope_entities) = mixed_box_set_scope.unwrap_or((None, None));
    let box_set_filters = BoxSetBrowseFilters {
        is_folder: requested_is_folder(q),
        exclude_tokens: &exclude_tokens,
        name_starts_with: q.name_starts_with.as_deref(),
        name_starts_with_or_greater: q.name_starts_with_or_greater.as_deref(),
        name_less_than: q.name_less_than.as_deref(),
        scope_library_ids: mixed_scope_libs.as_deref(),
        scope_entity_ids: mixed_scope_entities.as_deref(),
    };
    let list_item_ids = if has_mixed_box_set_scope {
        Some(csv_media_ids(q.list_item_ids.as_deref())?)
    } else {
        None
    };
    let mut collections = emby_catalog::collections::CollectionQuery {
        viewer_user_id: ctx.visibility_user_id,
        actor_is_admin: ctx.actor_is_admin,
        bypass_user_scope: ctx.admin_collection_bypass,
        include_user_data: has_user_context && q.enable_user_data != Some(false),
        is_favorite,
        start_index: 0,
        limit: None,
        list_item_ids: list_item_ids.as_deref().unwrap_or_default(),
        collection_ids: &requested_ids,
        extra: &box_set_filters,
        search_term: q.normalized_search_term(),
        sort_by: None,
        sort_order: None,
        projection: ItemProjection::Browse,
        fields: q.fields.as_deref(),
        enable_images: q.enable_images,
        enable_image_types: q.enable_image_types.as_deref(),
        image_type_limit: q.image_type_limit,
    };
    let mut collection_ids = if list_item_ids.is_some() {
        let mut keys = collections.browse_query(&access, flags);
        keys.include_user_data = false;
        emby_db::repo::collections::requested_collection_ids_in_scope(
            pool,
            &keys,
            box_set_filters.scope_library_ids,
            box_set_filters.scope_entity_ids,
        )
        .await?
    } else {
        Vec::new()
    };

    // Ordinary media requests keep their SQL limit. A genuine mixed page needs
    // narrow visible keys from each source before we can place the page boundary.
    let mixed = !person_ids.is_empty() || !roots.is_empty() || !collection_ids.is_empty();
    let mut positions = None;
    let mut mixed_total = None;
    if mixed {
        let order =
            requested_item_positions_with_virtual_entries(&requested_item_ids.entries, &roots);
        query.start_index = 0;
        query.limit = None;
        query.skip_total_count = true;
        if start_index > 0 || limit.is_some() {
            let mut media_ids =
                emby_db::repo::items::query_ordered_version_ids(pool, &query).await?;
            let (selected, total) = requested_page(
                &order,
                media_ids
                    .iter()
                    .chain(&person_ids)
                    .chain(&collection_ids)
                    .copied(),
                &roots,
                start_index,
                limit,
            );
            mixed_total = Some(total);
            roots.retain(|item| item["Id"].as_str().is_some_and(|id| selected.contains(id)));
            media_ids.retain(|id| selected.contains(&id.to_string()));
            person_ids.retain(|id| selected.contains(&id.to_string()));
            collection_ids.retain(|id| selected.contains(&id.to_string()));
            query.ids = Some(media_ids);
        }
        positions = Some(order);
    }

    let mut options = q.list_options(if ctx.is_user_scoped {
        ItemProjection::Browse
    } else {
        ItemProjection::GlobalBrowse
    });
    if query.user_id.is_none() {
        options.enable_user_data = Some(false);
    }
    query.fields = options.media_fields(Some(&query));
    let (media, people, total_count) = if include_people {
        query.user_id.get_or_insert(ctx.visibility_user_id);
        let page = emby_db::repo::items::query_mixed_items(
            pool,
            &query,
            &excluded_person_ids(&exclude_tokens),
            q.person_fields(query.skip_total_count),
        )
        .await?;
        (page.media, page.people, page.total_count)
    } else if only_people || query.ids.as_ref().is_some_and(Vec::is_empty) {
        (Vec::new(), Vec::new(), 0)
    } else {
        let page = emby_db::repo::items::query_items(pool, &query).await?;
        (page.items, Vec::new(), page.total_count)
    };
    let mut items = options
        .finalize_rows(state, media, ctx.visibility_user_id, &[], &access, None)
        .await?;
    if !people.is_empty() {
        let (positions, profiles): (Vec<_>, Vec<_>) = people
            .into_iter()
            .map(|(index, row)| {
                (
                    index,
                    person_record_to_dto(person_record_from_stored(row), Some(&state.server_id)),
                )
            })
            .unzip();
        // Media enrichment is batched by type. Restore the SQL positions without
        // reinterpreting any sort keys or applying the offset a second time.
        let mut media = items.into_iter();
        let mut page = Vec::with_capacity(positions.len() + media.len());
        for (position, person) in positions.into_iter().zip(q.project_people(profiles, true)) {
            page.extend(media.by_ref().take(position - page.len()));
            page.push(person);
        }
        page.extend(media);
        items = page;
    }
    if let Some(order) = positions {
        items.append(&mut roots);
        if !person_ids.is_empty() {
            query.ids = Some(person_ids);
            items.extend(
                person_items(
                    state,
                    ctx.visibility_user_id,
                    q,
                    query,
                    &exclude_tokens,
                    false,
                )
                .await?
                .0,
            );
        }
        if !collection_ids.is_empty() {
            collections.collection_ids = &collection_ids;
            items.extend(
                emby_catalog::collections::browse(
                    state.catalog_access(),
                    &state.server_id,
                    flags,
                    collections,
                )
                .await?
                .0,
            );
        }
        items.sort_by_key(|item| {
            item["Id"]
                .as_str()
                .and_then(|id| order.get(id))
                .copied()
                .unwrap_or(usize::MAX)
        });
        let total = mixed_total.unwrap_or(items.len() as i32);
        return Ok(q.paged_items(items, total));
    }
    Ok(q.paged_items(items, total_count as i32))
}

pub async fn query_items(
    state: Browse,
    auth: AuthenticatedUser,
    mut q: ItemsQuery,
) -> AppResult<Value> {
    // `LibraryId` is accepted by Emby's Items query surface but does not
    // restrict either the root browse or recursive result set. Drop it before
    // every downstream branch so it cannot subtly suppress virtual people or
    // change pagination while appearing to be ignored.
    q.library_id = None;
    let requested_user_id = parse_emby_query_user_id(q.user_id.as_deref())?;
    if let Some(user_id) = requested_user_id
        && !auth.is_admin
        && auth.user_id != user_id
    {
        return Err(AppError::Forbidden(
            "Cannot access another user's items".into(),
        ));
    }
    let value = execute_items_query(
        &state,
        ItemsQueryContext {
            visibility_user_id: requested_user_id.unwrap_or(auth.user_id),
            requested_user_id,
            is_user_scoped: false,
            actor_is_admin: auth.is_admin,
            admin_collection_bypass: auth.is_admin && requested_user_id.is_none(),
        },
        &ResolvedParent::new(q.parent_id.as_deref()),
        &q,
    )
    .await?;
    Ok(value)
}

pub async fn get_item_counts(
    state: Browse,
    auth: AuthenticatedUser,
    q: ItemCountsQuery,
) -> AppResult<Value> {
    let user_id = parse_emby_query_user_id(q.user_id.as_deref())?;
    if let Some(user_id) = user_id
        && !auth.is_admin
        && auth.user_id != user_id
    {
        return Err(AppError::Forbidden(
            "Cannot access another user's item counts".into(),
        ));
    }
    if q.is_favorite.is_some() && user_id.is_none() {
        return Err(AppError::FavoriteCountsWithoutUser);
    }

    let visibility_user_id = user_id.unwrap_or(auth.user_id);
    let access = UserAccessContext::load(state.catalog_access(), visibility_user_id).await?;
    let visible_libraries = access.visible_library_ids.clone();
    let admin_bypass = auth.is_admin && user_id.is_none();
    let counts = emby_db::repo::items::count_by_type_for_user_in_libraries_with_policy(
        &state.db,
        None,
        Some(&visible_libraries),
        user_id,
        q.is_favorite,
        access.visibility_policy(),
    )
    .await?;
    let mut result = ItemCounts::default();
    for (t, c) in counts {
        match t.as_str() {
            "Movie" => result.movie_count = c as i32,
            "Series" => result.series_count = c as i32,
            "Episode" => result.episode_count = c as i32,
            "Audio" => result.song_count = c as i32,
            "MusicAlbum" => result.album_count = c as i32,
            "MusicArtist" => result.artist_count = c as i32,
            "MusicVideo" => result.music_video_count = c as i32,
            "Trailer" => result.trailer_count = c as i32,
            "BoxSet" => result.box_set_count = c as i32,
            "Book" => result.book_count = c as i32,
            _ => result.item_count += c as i32,
        }
    }
    result.box_set_count +=
        visible_collection_count(&state, visibility_user_id, admin_bypass, q.is_favorite, &[])
            .await?;
    serde_json::to_value(result)
        .map_err(|error| AppError::InternalError(format!("Cannot encode item counts: {error}")))
}

fn normalize_prefix_include_types(raw: Option<&str>) -> Option<Vec<String>> {
    raw.and_then(|value| {
        let types: Vec<String> = value
            .split(',')
            .map(str::trim)
            .filter(|token| !token.is_empty())
            .map(str::to_ascii_lowercase)
            .collect();
        (!types.is_empty()).then_some(types)
    })
}

pub async fn get_item_prefixes(
    state: Browse,
    auth: AuthenticatedUser,
    q: ItemsQuery,
) -> AppResult<Value> {
    let pool = &state.db;
    let user_id = parse_emby_query_user_id(q.user_id.as_deref())?.unwrap_or(auth.user_id);
    if !auth.is_admin && auth.user_id != user_id {
        return Err(AppError::Forbidden(
            "Cannot access another user's item prefixes".into(),
        ));
    }
    let access = UserAccessContext::load(state.catalog_access(), user_id).await?;
    let parent_id = parse_optional_parent_id(q.parent_id.as_deref())?;
    let recursive = q.recursive.unwrap_or(true);
    let include_types = normalize_prefix_include_types(q.include_item_types.as_deref());
    let use_pinyin_sort = state.search_sort_flags().await.enable_pinyin_sort;
    use emby_catalog::virtual_libraries::ResolvedScope;
    match emby_catalog::virtual_libraries::resolve_virtual_library_matched_scope(
        pool,
        parent_id,
        &access,
        user_id,
        include_types.clone(),
    )
    .await?
    {
        ResolvedScope::Physical => {}
        ResolvedScope::Empty => return Ok(Value::Array(Vec::new())),
        ResolvedScope::Matched(vscope) => {
            let rows = emby_db::repo::taxonomy::list_name_prefixes_scoped_with_policy(
                pool,
                &vscope.effective_library_ids,
                Some(&vscope.allowed_lowercase_types),
                None,
                recursive,
                use_pinyin_sort,
                access.visibility_policy(),
                Some(&vscope.matched_entity_ids),
            )
            .await?;
            let items: Vec<Value> = rows
                .into_iter()
                .filter(|prefix| !prefix.is_empty())
                .map(|prefix| json!({ "Name": prefix }))
                .collect();
            return Ok(Value::Array(items));
        }
    }
    let rows = emby_db::repo::taxonomy::list_name_prefixes_scoped_with_policy(
        pool,
        &access.visible_library_ids,
        include_types.as_deref(),
        parent_id,
        recursive,
        use_pinyin_sort,
        access.visibility_policy(),
        None,
    )
    .await?;
    let items: Vec<Value> = rows
        .into_iter()
        .filter(|prefix| !prefix.is_empty())
        .map(|prefix| json!({ "Name": prefix }))
        .collect();
    Ok(Value::Array(items))
}

/// Legacy Emby exposes this route but the current reference server always
/// returns an empty JSON array, regardless of the optional query parameters.
/// It is a GET-only endpoint; non-GET methods use the normal file-not-found
/// response rather than Axum's automatic HEAD or 405 behavior.
pub async fn get_items_intros(state: Browse, auth: AuthenticatedUser) -> AppResult<Vec<Value>> {
    require_admin(&auth)?;
    let rows = emby_db::repo::items::list_episode_intros(&state.db).await?;
    Ok(rows
        .into_iter()
        .map(|(id, path, start, end)| intro_debug_info(id, &path, start, end))
        .collect::<Vec<_>>())
}

pub(super) fn intro_debug_info(id: i64, path: &str, start: i64, end: i64) -> Value {
    json!({
        "Id": id,
        "Path": path,
        "Start": start,
        "End": end
    })
}

pub fn parse_item_resource_id(id: &str) -> AppResult<i64> {
    parse_media_id(id).ok_or_else(|| AppError::ValidationError("Invalid item ID".into()))
}

pub async fn set_item_public(
    state: Browse,
    auth: AuthenticatedUser,
    id: String,
    is_public: bool,
) -> AppResult<()> {
    require_admin(&auth)?;
    let uid = parse_item_resource_id(&id)?;
    if emby_db::repo::items::set_item_public(&state.db, uid, is_public).await? {
        state.media_cache.invalidate_media_read_cache().await;
    }
    Ok(())
}

async fn person_items(
    state: &Browse,
    user_id: Uuid,
    q: &ItemsQuery,
    query: ItemQuery,
    exclude_tokens: &[String],
    global: bool,
) -> AppResult<(Vec<Value>, i64)> {
    let fields = q.person_fields(query.skip_total_count);
    let (people, total) = virtual_people_page(
        people_context(state),
        user_id,
        query,
        exclude_tokens,
        global,
        fields,
    )
    .await?;
    Ok((q.project_people(people, global), total))
}

pub async fn get_user_items(
    state: Browse,
    auth: AuthenticatedUser,
    user_id_str: String,
    mut q: ItemsQuery,
) -> AppResult<Value> {
    // See the unscoped route: Emby ignores this argument across the user
    // Items endpoint too, including recursive requests.
    q.library_id = None;
    let user_id = authorized_item_path_user_id(&auth, &user_id_str)?;
    let parent = ResolvedParent::new(q.parent_id.as_deref());
    execute_items_query(
        &state,
        ItemsQueryContext {
            visibility_user_id: user_id,
            requested_user_id: Some(user_id),
            is_user_scoped: true,
            actor_is_admin: auth.is_admin,
            admin_collection_bypass: false,
        },
        &parent,
        &q,
    )
    .await
}

async fn get_child_items_by_type(
    state: &Browse,
    auth: &AuthenticatedUser,
    user_id_str: &str,
    id_str: &str,
    item_type: &str,
) -> AppResult<Vec<BaseItemDto>> {
    let user_id = authorized_item_path_user_id(auth, user_id_str)?;
    let item_id = parse_item_resource_id(id_str)?;
    require_item_access(state.catalog_access(), user_id, item_id).await?;
    let access = UserAccessContext::load(state.catalog_access(), user_id).await?;
    let mut query = ItemQuery {
        parent_id: Some(item_id),
        item_type: Some(item_type.into()),
        skip_total_count: true,
        ..Default::default()
    };
    access.apply_to_item_query(&mut query);
    query.library_ids = None;
    let result = emby_db::repo::items::query_items(&state.db, &query).await?;
    let server_id = state.server_id.as_str();
    let items: Vec<BaseItemDto> = result
        .items
        .into_iter()
        .map(|row| {
            let mut dto = access.item_dto(row, server_id);
            if !access.can_download {
                dto.can_download = Some(false);
            }
            dto
        })
        .collect();
    Ok(items)
}

pub async fn get_local_trailers(
    state: Browse,
    auth: AuthenticatedUser,
    (user_id_str, id_str): (String, String),
) -> AppResult<Vec<BaseItemDto>> {
    get_child_items_by_type(&state, &auth, &user_id_str, &id_str, "Trailer").await
}

pub async fn get_special_features(
    state: Browse,
    auth: AuthenticatedUser,
    (user_id_str, id_str): (String, String),
) -> AppResult<Vec<BaseItemDto>> {
    get_child_items_by_type(&state, &auth, &user_id_str, &id_str, "Clip").await
}

#[cfg(test)]
mod query_unit_tests {
    use super::*;

    #[test]
    fn search_term_normalization_trims_and_drops_blank_input() {
        let blank = ItemsQuery {
            search_term: Some("   \t\n  ".into()),
            ..Default::default()
        };
        assert_eq!(blank.normalized_search_term(), None);

        let spaced = ItemsQuery {
            search_term: Some("  Star Wars  ".into()),
            ..Default::default()
        };
        assert_eq!(spaced.normalized_search_term(), Some("Star Wars"));
    }

    #[test]
    fn prefix_include_item_types_normalizes_comma_only_to_none() {
        assert_eq!(normalize_prefix_include_types(None), None);
        assert_eq!(normalize_prefix_include_types(Some("")), None);
        assert_eq!(normalize_prefix_include_types(Some(" , ,  ")), None);
        assert_eq!(
            normalize_prefix_include_types(Some(" Movie , Series ")),
            Some(vec!["movie".into(), "series".into()])
        );
    }

    #[test]
    fn playlist_name_bounds_and_filter_exclusion_semantics() {
        let hash_q = ItemsQuery {
            name_starts_with: Some("#".into()),
            ..Default::default()
        };
        // With pinyin sort enabled, '#' matches numeric/punctuation and excludes letters/Chinese.
        assert!(playlist_name_matches_bounds(
            "2024 Favorites",
            &hash_q,
            true
        ));
        assert!(playlist_name_matches_bounds("#1 Queue", &hash_q, true));
        assert!(playlist_name_matches_bounds("!Urgent", &hash_q, true));
        assert!(!playlist_name_matches_bounds("中文歌单", &hash_q, true));
        assert!(!playlist_name_matches_bounds("Action", &hash_q, true));
        // With pinyin sort disabled, '#' is literal prefix.
        assert!(playlist_name_matches_bounds("#1 Queue", &hash_q, false));
        assert!(!playlist_name_matches_bounds(
            "2024 Favorites",
            &hash_q,
            false
        ));

        // Unavailable media/metadata predicates exclude playlists fail-closed.
        let hd_q = ItemsQuery {
            is_hd: Some(true),
            ..Default::default()
        };
        let mut hd_meta = ItemQuery::default();
        apply_metadata_item_filters(&hd_q, &mut hd_meta).unwrap();
        assert!(playlist_filters_exclude_all(&hd_q, &hd_meta));

        // Negative presence / non-favorite checks keep playlists eligible.
        let ok_q = ItemsQuery {
            is_favorite: Some(false),
            has_tmdb_id: Some(false),
            has_subtitles: Some(false),
            exclude_tags: Some("Hidden".into()),
            ..Default::default()
        };
        let mut ok_meta = ItemQuery::default();
        apply_metadata_item_filters(&ok_q, &mut ok_meta).unwrap();
        assert!(!playlist_filters_exclude_all(&ok_q, &ok_meta));
    }

    #[test]
    fn external_list_filters_preserve_all_extended_item_predicates() {
        let q = ItemsQuery {
            search_term: Some("  Dune  ".into()),
            any_provider_id_equals: Some("Tmdb.693134".into()),
            has_tmdb_id: Some(true),
            has_tvdb_id: Some(false),
            is_hd: Some(true),
            is_4k: Some(true),
            has_subtitles: Some(true),
            has_official_rating: Some(true),
            has_parental_rating: Some(true),
            official_ratings: Some("PG-13".into()),
            video_codecs: Some("hevc".into()),
            audio_codecs: Some("eac3".into()),
            subtitle_codecs: Some("srt".into()),
            containers: Some("mkv".into()),
            min_premiere_date: Some("2024-01-01".into()),
            max_premiere_date: Some("2024-12-31".into()),
            person_ids: Some("42".into()),
            ..Default::default()
        };
        let mut item_q = ItemQuery::default();
        apply_metadata_item_filters(&q, &mut item_q).unwrap();
        apply_person_filters(&mut item_q, q.person_ids.as_deref(), None, None);
        let (ext, force_empty) = external_list_filters_from_items_query(&q, &item_q).unwrap();
        assert!(!force_empty);
        assert_eq!(ext.search_term, Some("Dune"));
        assert_eq!(
            ext.any_provider_id_equals,
            Some(vec![("Tmdb".into(), "693134".into())])
        );
        assert_eq!(
            ext.provider_id_presence,
            vec![("Tmdb".into(), true), ("Tvdb".into(), false)]
        );
        assert_eq!(ext.is_hd, Some(true));
        assert_eq!(ext.is_4k, Some(true));
        assert_eq!(ext.has_subtitles, Some(true));
        assert_eq!(ext.has_official_rating, Some(true));
        assert_eq!(ext.has_parental_rating, Some(true));
        assert_eq!(ext.official_ratings, Some(vec!["PG-13".into()]));
        assert_eq!(ext.video_codecs, Some(vec!["hevc".into()]));
        assert_eq!(ext.audio_codecs, Some(vec!["eac3".into()]));
        assert_eq!(ext.subtitle_codecs, Some(vec!["srt".into()]));
        assert_eq!(ext.containers, Some(vec!["mkv".into()]));
        assert!(ext.min_premiere_date.is_some());
        assert!(ext.max_premiere_date.is_some());
        assert_eq!(ext.person_ids, Some(vec!["42".into()]));
    }
}
