//! Shared Emby list projection and page enrichment for browse, charts and detail.
pub(crate) mod charts;
pub(crate) mod params;
pub(crate) mod parent;
pub(crate) mod rules;

pub(crate) fn people_context(state: &ApiState) -> emby_catalog::people::PeopleContext<'_> {
    emby_catalog::people::PeopleContext {
        access: state.catalog_access(),
        server_id: &state.config.server_id,
    }
}

use crate::{ApiError, ApiResult, state::ApiState};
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
pub async fn apply_user_download_policy_to_items(
    state: &ApiState,
    items: &mut [BaseItemDto],
    user_id: Uuid,
) -> ApiResult<()> {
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

pub(crate) struct ListState {
    access: emby_catalog::access::CatalogAccess,
    media_cache: emby_catalog::MediaReadCache,
    pub server_id: String,
}
impl axum::extract::FromRef<ApiState> for ListState {
    fn from_ref(state: &ApiState) -> Self {
        Self {
            access: emby_catalog::access::CatalogAccess::new(
                state.db.clone(),
                state.authorization.clone(),
            ),
            media_cache: state.media_cache.clone(),
            server_id: state.config.server_id.clone(),
        }
    }
}
impl ListState {
    pub fn actor(
        &self,
        auth: &crate::middleware::auth::AuthenticatedUser,
    ) -> emby_catalog::lists::ListActor<'_> {
        emby_catalog::lists::ListActor {
            service: self.access.service(),
            media_cache: &self.media_cache,
            user_id: auth.user_id,
            is_admin: auth.is_admin,
        }
    }
}

impl From<emby_catalog::lists::ListAccessError> for ApiError {
    fn from(value: emby_catalog::lists::ListAccessError) -> Self {
        use emby_catalog::lists::ListAccessError;
        match value {
            ListAccessError::MissingPlaylist => crate::access::emby_object_ref_error(),
            ListAccessError::Forbidden(reason) => ApiError::Forbidden(reason.into()),
            ListAccessError::Database(error) => error.into(),
        }
    }
}
