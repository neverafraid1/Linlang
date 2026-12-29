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
    tv_metadata::{apply_tv_counts, attach_tv_folder_metadata_for_projection},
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
        let mut items = rows_to_list_dtos_off_thread(
            state,
            rows,
            Some(state.server_id.as_str()),
            self.projection,
            self.fields,
        )
        .await?;
        let pool = &state.db;
        let policy = access.visibility_policy();
        let include_user_data = self.enable_user_data != Some(false);
        let targets = (include_user_data && preloaded.is_none())
            .then(|| ListEnrichmentTargets::from_items(&items, self.include_tv_counts));
        let ((), loaded) = tokio::try_join!(
            attach_tv_folder_metadata_for_projection(
                pool,
                &mut items,
                self.projection,
                self.fields,
                self.enable_images,
                preloaded_series,
                policy,
            ),
            async {
                match targets {
                    Some(targets) => targets.preload(pool, user_id, policy).await.map(Some),
                    None => Ok(None),
                }
            },
        )?;
        if include_user_data {
            let data = preloaded.or(loaded.as_ref());
            attach_user_data_with_access(pool, &mut items, user_id, access.can_download, data)
                .await?;
            if self.include_tv_counts
                && let Some(data) = data
            {
                apply_tv_counts(&mut items, &data.tv_counts);
            }
        } else {
            for item in &mut items {
                apply_download_capability(item, access.can_download);
            }
        }
        Ok(project_items_with_image_options(
            items,
            self.projection,
            self.fields,
            self.enable_images,
            self.enable_image_types,
            self.image_type_limit,
        ))
    }
}

/// Every cached home feed projects items for one viewer. Include the same
/// visibility and download policy regardless of how the feed selected rows.
fn feed_cache_key(
    name: &str,
    user_id: Uuid,
    access: &UserAccessContext,
    query: impl serde::Serialize,
) -> AppResult<String> {
    use sha2::Digest;
    let scope = params::catalog_cache_key_fragment(access, None, false, None);
    let bytes = serde_json::to_vec(&(scope, access.can_download, query)).map_err(|error| {
        AppError::InternalError(format!("Cannot encode {name} cache key: {error}"))
    })?;
    Ok(format!(
        "{name}:{user_id}:{}",
        hex::encode(sha2::Sha256::digest(bytes))
    ))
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
    jobs: crate::runtime::JobRuntime,
    db: emby_db::PgPool,
    server_id: String,
    events: crate::runtime::LibraryEvents,
    resources: crate::resource_ids::ResourceLookup,
    libraries: crate::library_admin::LibraryAdmin,
    media_cache: emby_catalog::MediaReadCache,
    pub probes: crate::media_probe::PlaybackProbes,
    item_dto_gate: Arc<DynamicGate>,
}
impl crate::runtime::ServiceFactory {
    pub fn browse(&self) -> Browse {
        Browse {
            jobs: self.jobs.clone(),
            events: self.library_events(),
            db: self.db.clone(),
            server_id: self.config.server_id.clone(),
            resources: self.resources(),
            libraries: self.library_admin(),
            media_cache: self.media_cache.clone(),
            probes: self.playback_probes(),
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
