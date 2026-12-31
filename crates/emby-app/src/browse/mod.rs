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
        ItemProjection, media_fields_for_list, project_items_with_image_options, projection_keys,
        rows_to_list_dtos_with_server_id,
    },
    tv_metadata::{apply_tv_counts, attach_tv_folder_metadata_for_projection},
    user_data::{ListUserData, apply_download_capability},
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

fn image_requested(
    enable_images: Option<bool>,
    types: Option<&str>,
    limit: Option<i32>,
    kind: &str,
) -> bool {
    enable_images != Some(false)
        && limit.is_none_or(|n| n > 0)
        && types.is_none_or(|list| {
            list.split(',')
                .any(|name| name.trim().eq_ignore_ascii_case(kind))
        })
}

fn person_list_fields(
    fields: Option<&str>,
    load_primary: bool,
    skip_total_count: bool,
) -> emby_db::repo::people::PersonListFields {
    let keys = projection_keys(ItemProjection::Person, fields, "Person", false);
    emby_db::repo::people::PersonListFields {
        provider_ids: keys.contains("ProviderIds"),
        external_urls: keys.contains("ExternalUrls"),
        skip_images: !load_primary,
        skip_total_count,
    }
}

impl<'a> ItemListOptions<'a> {
    // An empty image projection can still require empty arrays on the wire.
    // Keep the original options for serialization and skip the SQL payload.
    fn load_images(&self) -> bool {
        self.projection == ItemProjection::Detail
            || (self.enable_images != Some(false)
                && self.image_type_limit.is_none_or(|limit| limit > 0)
                && self
                    .enable_image_types
                    .is_none_or(|types| types.split(',').any(|name| !name.trim().is_empty())))
    }

    pub(crate) fn media_fields(
        &self,
        query: Option<&emby_db::repo::items::ItemQuery>,
    ) -> emby_db::repo::items::MediaItemFields {
        media_fields_for_list(
            self.projection,
            self.fields,
            self.enable_images,
            self.load_images(),
            query,
        )
    }

    /// Converts media item rows into projected Emby JSON values, offloading
    /// large pages off Tokio worker threads and reusing the visible parent
    /// rows already loaded for this request.
    pub(crate) async fn finalize_rows(
        self,
        state: &Browse,
        rows: Vec<emby_db::models::MediaItemRow>,
        user_id: Uuid,
        parents: &[std::sync::Arc<emby_db::repo::items::TvFolder>],
        access: &UserAccessContext,
        preloaded: Option<&ListUserData>,
    ) -> AppResult<Vec<Value>> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let include_user_data = self.enable_user_data != Some(false);
        let targets = (include_user_data && preloaded.is_none())
            .then(|| ListEnrichmentTargets::from_rows(&rows, self.include_tv_counts));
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
        let ((), loaded) = tokio::try_join!(
            attach_tv_folder_metadata_for_projection(
                pool,
                &state.media_cache,
                &mut items,
                self.projection,
                self.fields,
                Some(self.load_images()),
                parents,
                policy,
            ),
            async {
                match targets {
                    Some(targets) => targets.preload(pool, user_id, policy).await.map(Some),
                    None => Ok(None),
                }
            },
        )?;
        if include_user_data && let Some(data) = preloaded.or(loaded.as_ref()) {
            data.apply_to(&mut items, access.can_download);
            if self.include_tv_counts {
                if preloaded.is_some() && data.tv_counts.is_empty() {
                    // A chart filtered on favorites or play count only needed
                    // content state before slicing. Count just the page now.
                    emby_catalog::tv_metadata::attach_tv_counts(pool, &mut items, user_id, policy)
                        .await?;
                } else {
                    apply_tv_counts(&mut items, &data.tv_counts);
                }
            }
        } else {
            for item in &mut items {
                apply_download_capability(item, access.can_download);
            }
        }
        access.apply_stream_limit(&mut items);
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
    remote_client: bool,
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
            remote_client: false,
        }
    }
}
impl Browse {
    pub fn with_remote_client(mut self, is_remote: bool) -> Self {
        self.remote_client = is_remote;
        self
    }

    pub async fn network_settings(&self) -> AppResult<crate::runtime::ClientNetworkConfig> {
        self.libraries.runtime_config.client_network(&self.db).await
    }

    pub async fn load_access(&self, user_id: Uuid) -> AppResult<UserAccessContext> {
        let mut access = UserAccessContext::load(self.catalog_access(), user_id).await?;
        if self.remote_client {
            let global_limit = self
                .libraries
                .runtime_config
                .remote_client_bitrate_limit(&self.db)
                .await?;
            let cap = emby_core::media_info::effective_remote_bitrate_cap(
                access.remote_client_bitrate_limit,
                global_limit,
            );
            access = access.with_remote_bitrate_cap(cap);
        }
        Ok(access)
    }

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

#[test]
fn empty_image_selection_skips_both_item_and_parent_artwork() {
    let options = ItemListOptions {
        projection: ItemProjection::ShowBrowse,
        fields: None,
        enable_images: None,
        enable_image_types: None,
        image_type_limit: None,
        enable_user_data: None,
        include_tv_counts: false,
    };
    for (limit, types, enabled, expect) in [
        (None, None, None, true),
        (Some(0), Some("Primary"), Some(true), false),
        (None, Some(" , "), None, false),
        (Some(1), Some("Logo"), None, true),
        (Some(1), Some("Primary"), Some(false), false),
    ] {
        let selected = ItemListOptions {
            image_type_limit: limit,
            enable_image_types: types,
            enable_images: enabled,
            ..options
        };
        assert_eq!(selected.load_images(), expect);
        assert_eq!(selected.media_fields(None).images, expect);
        assert!(!selected.media_fields(None).primary_image_only);
        let ratio = ItemListOptions {
            fields: Some("PrimaryImageAspectRatio"),
            ..selected
        }
        .media_fields(None);
        assert_eq!(ratio.primary_image_only, enabled != Some(false) && !expect);
    }
}
