//! Shared Emby list projection and page enrichment for browse, charts and detail.
mod tv_metadata;
pub use tv_metadata::*;
pub(crate) mod rules;

use crate::{ApiError, ApiResult, resource_ids::parse_media_id, state::ApiState};
use emby_app::access::UserAccessContext;
use emby_catalog::{
    item_dto::normalize_people_for_item,
    projection::{
        ItemProjection, project_items_with_image_options, projection_keys,
        rows_to_list_dtos_with_server_id,
    },
    user_data::{default_user_data_with_favorite, user_data_json},
};
use emby_dto::base_item::{BaseItemDto, BaseItemPerson};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

/// Materializing a large page deserializes several JSON columns for every item.
/// Run typical browse pages (<= 100 items) inline to avoid thread-handoff
/// latency, and offload wider pages to blocking threads capped by a semaphore
/// so wide bursts cannot starve playback heartbeats.
pub(crate) async fn rows_to_list_dtos_off_thread(
    state: &ApiState,
    rows: Vec<emby_db::models::MediaItemRow>,
    server_id: Option<&str>,
    projection: ItemProjection,
    fields: Option<&str>,
) -> ApiResult<Vec<BaseItemDto>> {
    if rows.len() <= 100 {
        return Ok(rows_to_list_dtos_with_server_id(
            rows, server_id, projection, fields,
        ));
    }
    let permit = state.acquire_item_dto_permit().await?;
    let server_id = server_id.map(str::to_owned);
    let fields = fields.map(str::to_owned);
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        rows_to_list_dtos_with_server_id(rows, server_id.as_deref(), projection, fields.as_deref())
    })
    .await
    .map_err(|error| ApiError::InternalError(format!("Item DTO task failed: {error}")))
}

/// Options controlling list-level DTO enrichment and Emby field projection.
#[derive(Debug, Clone, Copy)]
pub struct ItemListOptions<'a> {
    pub projection: ItemProjection,
    pub fields: Option<&'a str>,
    pub enable_images: Option<bool>,
    pub enable_image_types: Option<&'a str>,
    pub image_type_limit: Option<i32>,
    pub enable_user_data: Option<bool>,
    pub include_tv_counts: bool,
}

/// DTO keys that depend on the 10 wide JSONB columns omitted by the lite
/// `MediaItemRow` projection.
const LITE_OMITTED_KEYS: &[&str] = &[
    "People",
    "MediaSources",
    "MediaStreams",
    "Chapters",
    "ExternalUrls",
    "RemoteTrailers",
    "Genres",
    "GenreItems",
    "Studios",
    "Tags",
    "TagItems",
    "LockedFields",
    "Bitrate",
    "RealFrameRate",
    "HasSubtitles",
    "MediaSourceCount",
    "MimeType",
];

/// Returns `true` when the lite `MediaItemRow` projection supplies all fields
/// requested by `projection` and `fields` for every supported media type.
pub(crate) fn can_use_lite_projection_for(
    projection: ItemProjection,
    fields: Option<&str>,
) -> bool {
    const CHECKED_TYPES: &[&str] = &["Movie", "Series", "Season", "Episode", "Video", "Trailer"];
    CHECKED_TYPES.iter().all(|item_type| {
        let allowed = projection_keys(projection, fields, item_type, true);
        !LITE_OMITTED_KEYS.iter().any(|key| allowed.contains(key))
    })
}

use emby_catalog::user_data::ListUserData;

pub(crate) struct ListEnrichmentTargets {
    media_ids: Vec<i64>,
    series_ids: Vec<i64>,
    season_ids: Vec<i64>,
    include_tv_counts: bool,
}

impl ListEnrichmentTargets {
    pub(crate) fn from_items(items: &[BaseItemDto], include_tv_counts: bool) -> Self {
        let mut media_ids = Vec::with_capacity(items.len());
        let mut series_ids = Vec::new();
        let mut season_ids = Vec::new();
        for item in items {
            let Some(id) = item.id.as_deref().and_then(parse_media_id) else {
                continue;
            };
            media_ids.push(id);
            if include_tv_counts {
                match item.item_type.as_deref() {
                    Some("Series") => series_ids.push(id),
                    Some("Season") => season_ids.push(id),
                    _ => {}
                }
            }
        }
        media_ids.sort_unstable();
        media_ids.dedup();
        series_ids.sort_unstable();
        series_ids.dedup();
        season_ids.sort_unstable();
        season_ids.dedup();
        Self {
            media_ids,
            series_ids,
            season_ids,
            include_tv_counts,
        }
    }

    pub(crate) async fn preload(
        self,
        state: &ApiState,
        user_id: Uuid,
        access: Option<&UserAccessContext>,
    ) -> ApiResult<ListUserData> {
        let need_counts =
            self.include_tv_counts && (!self.series_ids.is_empty() || !self.season_ids.is_empty());
        let loaded_access;
        let resolved_access = if need_counts {
            Some(match access {
                Some(access) => access,
                None => {
                    loaded_access = UserAccessContext::load(state, user_id).await?;
                    &loaded_access
                }
            })
        } else {
            access
        };
        let (user_data, tv_counts) = tokio::try_join!(
            async {
                if self.media_ids.is_empty() {
                    Ok(HashMap::new())
                } else {
                    emby_db::repo::playstate::get_for_user_and_ids(
                        &state.db,
                        user_id,
                        &self.media_ids,
                    )
                    .await
                }
            },
            async {
                if let Some(acc) = resolved_access.filter(|_| need_counts) {
                    emby_db::repo::items::get_tv_folder_counts(
                        &state.db,
                        &self.series_ids,
                        &self.season_ids,
                        user_id,
                        acc.visibility_policy(),
                    )
                    .await
                } else {
                    Ok(HashMap::new())
                }
            },
        )?;
        Ok(ListUserData {
            user_data,
            tv_counts,
        })
    }
}

impl<'a> ItemListOptions<'a> {
    /// Returns `true` when the lite `MediaItemRow` projection covers the requested
    /// fields across media types.
    pub(crate) fn can_use_lite_projection(&self) -> bool {
        can_use_lite_projection_for(self.projection, self.fields)
    }

    /// Returns `true` when the lite `MediaItemRow` projection covers the requested
    /// `Episode` fields.
    pub(crate) fn can_use_episode_lite_projection(&self) -> bool {
        let allowed = projection_keys(self.projection, self.fields, "Episode", true);
        !LITE_OMITTED_KEYS.iter().any(|key| allowed.contains(key))
    }

    /// Converts media item rows into projected Emby JSON values, offloading
    /// large pages off Tokio worker threads and reusing a preloaded parent
    /// `Series` row to avoid redundant database lookups.
    pub(crate) async fn finalize_rows(
        self,
        state: &ApiState,
        rows: Vec<emby_db::models::MediaItemRow>,
        user_id: Uuid,
        preloaded_series: Option<&emby_db::models::MediaItemRow>,
        access: &UserAccessContext,
        preloaded: Option<&ListUserData>,
    ) -> ApiResult<Vec<Value>> {
        let items = rows_to_list_dtos_off_thread(
            state,
            rows,
            Some(state.config.server_id.as_str()),
            self.projection,
            self.fields,
        )
        .await?;
        finalize_item_list_with_parent_series(
            state,
            items,
            user_id,
            self,
            preloaded_series,
            Some(access),
            preloaded,
        )
        .await
    }
}

/// Unified list-finalization pipeline: enriches TV folder metadata and parent
/// Series artwork, attaches per-user `UserData` (or download policy), and
/// projects to the requested Emby wire shape.
pub async fn finalize_item_list(
    state: &ApiState,
    items: Vec<BaseItemDto>,
    user_id: Uuid,
    options: ItemListOptions<'_>,
) -> ApiResult<Vec<Value>> {
    finalize_item_list_with_parent_series(state, items, user_id, options, None, None, None).await
}

async fn finalize_item_list_with_parent_series(
    state: &ApiState,
    mut items: Vec<BaseItemDto>,
    user_id: Uuid,
    options: ItemListOptions<'_>,
    preloaded_series: Option<&emby_db::models::MediaItemRow>,
    access: Option<&UserAccessContext>,
    preloaded: Option<&ListUserData>,
) -> ApiResult<Vec<Value>> {
    if options.enable_user_data != Some(false) {
        let fresh_preloaded;
        let effective_preloaded = if let Some(preloaded) = preloaded {
            attach_tv_folder_metadata_for_projection_with_parent_series(
                state,
                &mut items,
                options.projection,
                options.fields,
                options.enable_images,
                preloaded_series,
            )
            .await?;
            preloaded
        } else {
            let targets = ListEnrichmentTargets::from_items(&items, options.include_tv_counts);
            let ((), loaded) = tokio::try_join!(
                attach_tv_folder_metadata_for_projection_with_parent_series(
                    state,
                    &mut items,
                    options.projection,
                    options.fields,
                    options.enable_images,
                    preloaded_series,
                ),
                targets.preload(state, user_id, access),
            )?;
            fresh_preloaded = loaded;
            &fresh_preloaded
        };
        if let Some(access) = access {
            attach_user_data_with_access(
                state,
                &mut items,
                user_id,
                access.can_download,
                Some(effective_preloaded),
            )
            .await?;
        } else {
            let downloads_allowed =
                emby_app::access::policy_allows(state, user_id, "EnableContentDownloading").await?;
            attach_user_data_with_access(
                state,
                &mut items,
                user_id,
                downloads_allowed,
                Some(effective_preloaded),
            )
            .await?;
        }
        if options.include_tv_counts {
            attach_counts_with_access(
                state,
                &mut items,
                user_id,
                access,
                Some(effective_preloaded),
            )
            .await?;
        }
    } else {
        attach_tv_folder_metadata_for_projection_with_parent_series(
            state,
            &mut items,
            options.projection,
            options.fields,
            options.enable_images,
            preloaded_series,
        )
        .await?;
        if let Some(access) = access {
            for item in &mut items {
                apply_download_capability(item, access.can_download);
            }
        } else {
            apply_user_download_policy_to_items(state, &mut items, user_id).await?;
        }
    }
    Ok(project_items_with_image_options(
        items,
        options.projection,
        options.fields,
        options.enable_images,
        options.enable_image_types,
        options.image_type_limit,
    ))
}

pub(crate) async fn attach_user_data_with_access(
    state: &ApiState,
    items: &mut [BaseItemDto],
    user_id: Uuid,
    downloads_allowed: bool,
    preloaded: Option<&ListUserData>,
) -> ApiResult<()> {
    let mut ids: Vec<i64> = items
        .iter()
        .filter_map(|item| item.id.as_deref().and_then(parse_media_id))
        .collect();
    ids.sort_unstable();
    ids.dedup();
    let loaded;
    let user_data = if let Some(data) = preloaded {
        &data.user_data
    } else {
        loaded = emby_db::repo::playstate::get_for_user_and_ids(&state.db, user_id, &ids).await?;
        &loaded
    };
    let has_people = items
        .iter()
        .any(|item| item.item_type.as_deref() == Some("Person"));
    let person_favorites = if has_people {
        emby_db::repo::people::favorite_ids(&state.db, user_id, &ids).await?
    } else {
        std::collections::HashSet::new()
    };

    for item in items {
        let item_user_data = item
            .id
            .as_deref()
            .and_then(parse_media_id)
            .and_then(|id| user_data.get(&id));
        let is_person = item.item_type.as_deref() == Some("Person");
        item.user_data = Some(
            item_user_data
                .map(|data| user_data_json(data, item.run_time_ticks))
                .unwrap_or_else(|| {
                    let is_favorite = is_person
                        && item
                            .id
                            .as_deref()
                            .and_then(parse_media_id)
                            .is_some_and(|id| person_favorites.contains(&id));
                    default_user_data_with_favorite(is_favorite)
                }),
        );
        apply_download_capability(item, downloads_allowed);
    }
    Ok(())
}

/// Applies user-scoped item capabilities even when a caller explicitly omits
/// `UserData`. Emby still exposes `CanDownload` according to policy in that
/// projection mode.
pub async fn apply_user_download_policy_to_items(
    state: &ApiState,
    items: &mut [BaseItemDto],
    user_id: Uuid,
) -> ApiResult<()> {
    let downloads_allowed =
        emby_app::access::policy_allows(state, user_id, "EnableContentDownloading").await?;
    for item in items {
        apply_download_capability(item, downloads_allowed);
    }
    Ok(())
}

pub(crate) fn apply_download_capability(dto: &mut BaseItemDto, downloads_allowed: bool) {
    if !downloads_allowed {
        dto.can_download = Some(false);
    }
}
