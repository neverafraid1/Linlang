//! Shared Emby list projection and page enrichment for browse, charts and detail.
pub(crate) mod charts;
pub mod params;
pub(crate) mod parent;

pub(crate) fn people_context(state: &Browse) -> emby_catalog::people::PeopleContext<'_> {
    emby_catalog::people::PeopleContext {
        access: state.catalog_access(),
        server_id: &state.server_id,
    }
}

use crate::{AppError, AppResult};
use emby_catalog::access::UserAccessContext;
use emby_catalog::{
    lists::ListEnrichmentTargets,
    projection::{
        ItemProjection, project_items_with_image_options, projection_keys,
        rows_to_list_dtos_with_server_id,
    },
    tv_metadata::{apply_tv_counts, attach_tv_folder_metadata_for_projection_with_parent_series},
    user_data::{ListUserData, apply_download_capability, attach_user_data_with_access},
};
use emby_dto::base_item::BaseItemDto;
use serde_json::Value;
use uuid::Uuid;

/// Materializing a large page deserializes several JSON columns for every item.
/// Run typical browse pages (<= 100 items) inline to avoid thread-handoff
/// latency, and offload wider pages to blocking threads capped by a semaphore
/// so wide bursts cannot starve playback heartbeats.
pub(crate) async fn rows_to_list_dtos_off_thread(
    state: &Browse,
    rows: Vec<emby_db::models::MediaItemRow>,
    server_id: Option<&str>,
    projection: ItemProjection,
    fields: Option<&str>,
) -> AppResult<Vec<BaseItemDto>> {
    if rows.len() <= 100 {
        return Ok(rows_to_list_dtos_with_server_id(
            rows, server_id, projection, fields,
        ));
    }
    let permit = state.item_dto_gate.acquire().await;
    let server_id = server_id.map(str::to_owned);
    let fields = fields.map(str::to_owned);
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        rows_to_list_dtos_with_server_id(rows, server_id.as_deref(), projection, fields.as_deref())
    })
    .await
    .map_err(|error| AppError::InternalError(format!("Item DTO task failed: {error}")))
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
        state: &Browse,
        rows: Vec<emby_db::models::MediaItemRow>,
        user_id: Uuid,
        preloaded_series: Option<&emby_db::models::MediaItemRow>,
        access: &UserAccessContext,
        preloaded: Option<&ListUserData>,
    ) -> AppResult<Vec<Value>> {
        let items = rows_to_list_dtos_off_thread(
            state,
            rows,
            Some(state.server_id.as_str()),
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
async fn finalize_item_list_with_parent_series(
    state: &Browse,
    mut items: Vec<BaseItemDto>,
    user_id: Uuid,
    options: ItemListOptions<'_>,
    preloaded_series: Option<&emby_db::models::MediaItemRow>,
    access: Option<&UserAccessContext>,
    preloaded: Option<&ListUserData>,
) -> AppResult<Vec<Value>> {
    let pool = &state.db;
    if options.enable_user_data != Some(false) {
        let fresh_preloaded;
        let effective_preloaded = if let Some(preloaded) = preloaded {
            attach_tv_folder_metadata_for_projection_with_parent_series(
                pool,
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
                    pool,
                    &mut items,
                    options.projection,
                    options.fields,
                    options.enable_images,
                    preloaded_series,
                ),
                async {
                    let loaded_access;
                    let policy = if targets.needs_counts() {
                        let context = match access {
                            Some(context) => context,
                            None => {
                                loaded_access =
                                    UserAccessContext::load(state.catalog_access(), user_id)
                                        .await?;
                                &loaded_access
                            }
                        };
                        Some(context.visibility_policy())
                    } else {
                        None
                    };
                    targets.preload(pool, user_id, policy).await
                },
            )?;
            fresh_preloaded = loaded;
            &fresh_preloaded
        };
        let downloads_allowed = match access {
            Some(access) => access.can_download,
            None => {
                emby_catalog::access::policy_allows(
                    state.catalog_access(),
                    user_id,
                    "EnableContentDownloading",
                )
                .await?
            }
        };
        attach_user_data_with_access(
            pool,
            &mut items,
            user_id,
            downloads_allowed,
            Some(effective_preloaded),
        )
        .await?;
        if options.include_tv_counts {
            apply_tv_counts(&mut items, &effective_preloaded.tv_counts);
        }
    } else {
        attach_tv_folder_metadata_for_projection_with_parent_series(
            pool,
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

/// Applies user-scoped item capabilities even when a caller explicitly omits
/// `UserData`. Emby still exposes `CanDownload` according to policy in that
/// projection mode.
async fn apply_user_download_policy_to_items(
    state: &Browse,
    items: &mut [BaseItemDto],
    user_id: Uuid,
) -> AppResult<()> {
    let downloads_allowed = emby_catalog::access::policy_allows(
        state.catalog_access(),
        user_id,
        "EnableContentDownloading",
    )
    .await?;
    for item in items {
        apply_download_capability(item, downloads_allowed);
    }
    Ok(())
}

pub(crate) fn hash_id_list(ids: &[i64]) -> String {
    use sha2::Digest;
    let mut digest = sha2::Sha256::new();
    for id in ids {
        digest.update(id.to_be_bytes());
    }
    hex::encode(digest.finalize())
}

pub fn hash_sorted_id_list(ids: &[i64]) -> String {
    let mut sorted = ids.to_vec();
    sorted.sort_unstable();
    hash_id_list(&sorted)
}

pub mod access;
pub mod discovery;
pub mod items;
pub mod lists;
pub mod taxonomy;
pub mod views;
use emby_core::concurrency::DynamicGate;
use std::sync::Arc;
#[derive(Clone)]
pub struct Browse {
    db: emby_db::PgPool,
    server_id: String,
    events: crate::runtime::LibraryEvents,
    resources: crate::resource_ids::ResourceLookup,
    libraries: crate::library_admin::LibraryAdmin,
    media_cache: emby_catalog::MediaReadCache,
    pub probes: crate::media_probe::PlaybackProbes,
    item_dto_gate: Arc<DynamicGate>,
}
impl crate::runtime::AppState {
    pub fn browse(&self) -> Browse {
        Browse {
            events: self.library_events(),
            db: self.db.clone(),
            server_id: self.config.server_id.clone(),
            resources: self.resources(),
            libraries: self.library_admin(),
            media_cache: self.media_cache.clone(),
            probes: crate::media_probe::PlaybackProbes::new(self),
            item_dto_gate: Arc::new(DynamicGate::new(
                emby_core::config::default_item_dto_concurrency(),
            )),
        }
    }
}
impl Browse {
    pub fn set_item_dto_concurrency(&self, limit: usize) {
        self.item_dto_gate
            .set_limit(limit.clamp(1, emby_core::config::MAX_ITEM_DTO_CONCURRENCY));
    }
    pub fn item_dto_gate(&self) -> Arc<DynamicGate> {
        self.item_dto_gate.clone()
    }
    pub fn catalog_access(&self) -> emby_catalog::access::AccessService<'_> {
        self.libraries.catalog_access()
    }
    async fn search_sort_flags(&self) -> emby_catalog::SearchSortFlags {
        let config = self.libraries.runtime_config.read().await;
        emby_catalog::SearchSortFlags {
            enable_chinese_search: config.enhancements.enable_chinese_search,
            enable_pinyin_sort: config.enhancements.enable_pinyin_sort,
        }
    }
}
fn encode(value: Value) -> AppResult<bytes::Bytes> {
    serde_json::to_vec(&value)
        .map(bytes::Bytes::from)
        .map_err(|error| AppError::InternalError(format!("Cannot encode media response: {error}")))
}
