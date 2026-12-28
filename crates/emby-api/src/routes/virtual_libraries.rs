//! Admin CRUD, preview, templates, and shared query evaluation for dynamic
//! virtual smart libraries (`/Linlang/VirtualLibraries/*`).

use crate::catalog::rules::config_to_dto;
use crate::catalog::rules::{
    parse_optional_adopt_collection_id, parse_positive_ids, resolve_overview_update,
};
use emby_app::smart_collections::{
    evaluate_smart_collection_matched_ids, lock_smart_collection_sync,
    parse_smart_collection_config, sync_smart_collection_members_locked,
};
use emby_catalog::library_admin::{
    CollectionDestination, CollectionRule, LibraryAdminService, LibraryDeleteIntent,
    validate_source_libraries,
};
use emby_catalog::virtual_libraries::{
    TICKS_PER_MINUTE, apply_virtual_library_config_to_item_query,
};
use std::collections::{HashMap, HashSet};

use crate::error::{ApiError, ApiResult};
use axum::{
    Json, Router,
    extract::{Extension, Path, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post, put},
};
use emby_core::{
    state::MediaResourceKind,
    virtual_library::{
        VirtualHdrFilter, VirtualLibraryConfig, VirtualLibraryMode, VirtualRandomPickEvery,
        VirtualResolutionFilter, VirtualWatchedFilter, builtin_templates,
        normalize_external_id_token,
    },
};
use emby_db::{
    models::{LibraryRow, SmartCollectionRow},
    repo::items::ItemQuery,
};
use emby_dto::admin::{
    SmartCollectionSyncResponse, UpsertVirtualLibraryRequest, VirtualHdrFilterDto,
    VirtualLibraryConfigDto, VirtualLibraryDto, VirtualLibraryListResponse, VirtualLibraryModeDto,
    VirtualLibraryPreviewItem, VirtualLibraryPreviewRequest, VirtualLibraryPreviewResponse,
    VirtualLibraryTemplateDto, VirtualLibraryTemplatesResponse, VirtualOutputModeDto,
    VirtualRandomPickEveryDto, VirtualResolutionFilterDto, VirtualWatchedFilterDto,
};
use serde_json::{Value, json};

use crate::access::{UserAccessContext, require_admin};
use crate::middleware::auth::AuthenticatedUser;
use crate::resource_ids::parse_media_id;
use crate::state::ApiState;
use emby_catalog::libraries::library_primary_image_tags;
use emby_catalog::presentation::emby_date;

const DEFAULT_PREVIEW_LIMIT: i64 = 24;
const MAX_PREVIEW_LIMIT: i64 = 100;
const MAX_EXTERNAL_IDS_INPUT: usize = 250;
const SMART_COLLECTION_GLOBAL_RULE_ERROR: &str = "智能合集（BoxSet）为全局共享合集，不支持绑定单用户观看状态或猜你喜欢模式；请改用「虚拟媒体库」或将观看状态设为「不限」";

pub fn router() -> Router<ApiState> {
    Router::new()
        .route(
            "/Linlang/VirtualLibraries",
            get(list_virtual_libraries).post(create_virtual_library),
        )
        .route(
            "/Linlang/VirtualLibraries/Preview",
            post(preview_virtual_library),
        )
        .route(
            "/Linlang/VirtualLibraries/Templates",
            get(get_virtual_library_templates),
        )
        .route(
            "/Linlang/VirtualLibraries/{id}",
            put(update_virtual_library).delete(delete_virtual_library),
        )
        .route(
            "/Linlang/VirtualLibraries/{id}/Sync",
            post(sync_smart_collection_handler),
        )
}

fn validate_external_id_inputs(values: &[String]) -> Result<(), String> {
    let mut seen = HashSet::new();
    for raw in values {
        for piece in raw.split([',', ';', '\n', '\r', '\t', ' ']) {
            let trimmed = piece.trim();
            if trimmed.is_empty() {
                continue;
            }
            let Some(canonical) = normalize_external_id_token(trimmed) else {
                return Err(format!(
                    "无效的外部 ID '{trimmed}'：请使用 IMDb ID（如 tt0029583）或 TMDB ID（如 tmdb:441705 / 纯数字）"
                ));
            };
            seen.insert(canonical);
        }
    }
    if seen.len() > MAX_EXTERNAL_IDS_INPUT {
        return Err("指定外部 ID 数量不能超过 250 个".into());
    }
    Ok(())
}

pub(crate) fn dto_to_config(dto: &VirtualLibraryConfigDto) -> Result<VirtualLibraryConfig, String> {
    let source_library_ids = parse_positive_ids(&dto.source_library_ids, "SourceLibraryIds")?;
    let pinned_item_ids = parse_positive_ids(&dto.pinned_item_ids, "PinnedItemIds")?;
    validate_external_id_inputs(&dto.external_ids)?;
    let external_list_id = dto
        .external_list_id
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(|raw| {
            raw.parse::<i64>().ok().filter(|&id| id > 0).ok_or_else(|| {
                format!("Invalid ExternalListId '{raw}': must be a positive integer")
            })
        })
        .transpose()?;
    Ok(VirtualLibraryConfig {
        mode: match dto.mode {
            VirtualLibraryModeDto::Rules => VirtualLibraryMode::Rules,
            VirtualLibraryModeDto::TasteRecommend => VirtualLibraryMode::TasteRecommend,
            VirtualLibraryModeDto::ExternalList => VirtualLibraryMode::ExternalList,
        },
        source_library_ids,
        genres: dto.genres.clone(),
        exclude_genres: dto.exclude_genres.clone(),
        tags: dto.tags.clone(),
        exclude_tags: dto.exclude_tags.clone(),
        min_year: dto.min_year,
        max_year: dto.max_year,
        min_community_rating: dto.min_community_rating,
        max_community_rating: dto.max_community_rating,
        min_runtime_minutes: dto.min_runtime_minutes,
        max_runtime_minutes: dto.max_runtime_minutes,
        production_locations: dto.production_locations.clone(),
        studios: dto.studios.clone(),
        people: dto.people.clone(),
        external_ids: dto.external_ids.clone(),
        resolution: match dto.resolution {
            VirtualResolutionFilterDto::Any => VirtualResolutionFilter::Any,
            VirtualResolutionFilterDto::Uhd4k => VirtualResolutionFilter::Uhd4k,
            VirtualResolutionFilterDto::Hd => VirtualResolutionFilter::Hd,
        },
        hdr_mode: match dto.hdr_mode {
            VirtualHdrFilterDto::Any => VirtualHdrFilter::Any,
            VirtualHdrFilterDto::Hdr => VirtualHdrFilter::Hdr,
            VirtualHdrFilterDto::DolbyVision => VirtualHdrFilter::DolbyVision,
            VirtualHdrFilterDto::Hdr10 => VirtualHdrFilter::Hdr10,
        },
        added_within_days: dto.added_within_days,
        watched_filter: match dto.watched_filter {
            VirtualWatchedFilterDto::Any => VirtualWatchedFilter::Any,
            VirtualWatchedFilterDto::Played => VirtualWatchedFilter::Played,
            VirtualWatchedFilterDto::Unplayed => VirtualWatchedFilter::Unplayed,
            VirtualWatchedFilterDto::Favorite => VirtualWatchedFilter::Favorite,
        },
        taste_seed_days: dto.taste_seed_days,
        default_sort_by: dto.default_sort_by.clone(),
        default_sort_order: dto.default_sort_order.clone(),
        random_pick_every: match dto.random_pick_every {
            VirtualRandomPickEveryDto::None => VirtualRandomPickEvery::None,
            VirtualRandomPickEveryDto::Day => VirtualRandomPickEvery::Day,
            VirtualRandomPickEveryDto::Week => VirtualRandomPickEvery::Week,
        },
        max_items: dto.max_items,
        pinned_item_ids,
        external_list_id,
    }
    .normalized())
}

fn build_virtual_library_dto(
    lib: &LibraryRow,
    config: &VirtualLibraryConfig,
    primary_image_tag: Option<String>,
) -> VirtualLibraryDto {
    VirtualLibraryDto {
        id: lib.id.to_string(),
        name: lib.name.clone(),
        collection_type: lib.r#type.clone(),
        output_mode: VirtualOutputModeDto::VirtualLibrary,
        primary_image_tag,
        overview: None,
        created_at: emby_date(lib.created_at),
        matched_count: None,
        last_synced_at: None,
        config: config_to_dto(config),
    }
}

fn build_smart_collection_dto(
    row: &SmartCollectionRow,
    primary_image_tag: Option<String>,
) -> ApiResult<VirtualLibraryDto> {
    let config = parse_smart_collection_config(&row.config)?;
    Ok(VirtualLibraryDto {
        id: row.collection_id.to_string(),
        name: row.name.clone(),
        collection_type: row.collection_type.clone(),
        output_mode: VirtualOutputModeDto::Collection,
        primary_image_tag,
        overview: row.overview.clone(),
        created_at: emby_date(row.created_at),
        matched_count: Some(row.matched_count),
        last_synced_at: row.last_synced_at.map(emby_date),
        config: config_to_dto(&config),
    })
}

async fn collection_primary_image_tags(
    state: &ApiState,
    collection_ids: &[i64],
) -> ApiResult<HashMap<i64, String>> {
    if collection_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = emby_db::repo::images::list_owner_primary_tags(
        &state.db,
        "Collection",
        collection_ids,
        true,
    )
    .await?;
    Ok(rows.into_iter().collect())
}

fn validate_upsert_fields(
    raw_name: &str,
    raw_collection_type: &str,
    raw_config: &VirtualLibraryConfigDto,
) -> ApiResult<(String, String, VirtualLibraryConfig)> {
    let name = raw_name.trim();
    if name.is_empty() {
        return Err(ApiError::ValidationError("虚拟媒体库名称不能为空".into()));
    }
    let collection_type = raw_collection_type.trim().to_ascii_lowercase();
    if !VirtualLibraryConfig::is_valid_collection_type(&collection_type) {
        return Err(ApiError::ValidationError(
            "CollectionType 仅支持 movies、tvshows 或 mixed".into(),
        ));
    }
    let config = dto_to_config(raw_config).map_err(ApiError::ValidationError)?;
    Ok((name.to_owned(), collection_type, config))
}

fn validate_output_mode_config(
    output_mode: VirtualOutputModeDto,
    config: &VirtualLibraryConfig,
) -> ApiResult<()> {
    if config.mode == VirtualLibraryMode::ExternalList || config.external_list_id.is_some() {
        return Err(ApiError::ValidationError(
            "外部榜单驱动的虚拟媒体库请通过 /Linlang/ExternalLists 接口创建与管理".into(),
        ));
    }
    if output_mode == VirtualOutputModeDto::Collection
        && (config.mode == VirtualLibraryMode::TasteRecommend
            || config.watched_filter != VirtualWatchedFilter::Any)
    {
        return Err(ApiError::ValidationError(
            SMART_COLLECTION_GLOBAL_RULE_ERROR.into(),
        ));
    }
    Ok(())
}

enum ExistingRuleTarget {
    VirtualLibrary(LibraryRow),
    SmartCollection(SmartCollectionRow),
}

async fn load_existing_rule_target(
    state: &ApiState,
    raw_id: &str,
) -> ApiResult<ExistingRuleTarget> {
    let target_id = parse_media_id(raw_id)
        .ok_or_else(|| ApiError::ValidationError("Invalid virtual library ID".into()))?;
    if let Some(library) = emby_db::repo::libraries::get_by_id(&state.db, target_id).await? {
        if library.virtual_library_config()?.is_none() {
            return Err(ApiError::ValidationError("目标媒体库不是虚拟媒体库".into()));
        }
        return Ok(ExistingRuleTarget::VirtualLibrary(library));
    }
    if let Some(smart_col) =
        emby_db::repo::smart_collections::get_by_collection_id(&state.db, target_id).await?
    {
        parse_smart_collection_config(&smart_col.config)?;
        return Ok(ExistingRuleTarget::SmartCollection(smart_col));
    }
    Err(ApiError::NotFound(format!(
        "Virtual library or smart collection {raw_id} not found"
    )))
}

async fn create_virtual_library_target(
    state: &ApiState,
    name: &str,
    collection_type: &str,
    config: &VirtualLibraryConfig,
) -> ApiResult<VirtualLibraryDto> {
    let mut options = json!({});
    VirtualLibraryConfig::write_into_library_options(&mut options, config)
        .map_err(|error| ApiError::ValidationError(error.to_string()))?;
    let id =
        emby_db::repo::libraries::insert(&state.db, name, collection_type, &json!([]), &options)
            .await?;
    state
        .media_cache
        .cache_media_resource_kind(id, MediaResourceKind::Library);
    state.invalidate_all_visible_library_ids().await;
    state.media_cache.invalidate_media_read_cache().await;

    let library = emby_db::repo::libraries::get_by_id(&state.db, id)
        .await?
        .ok_or_else(|| {
            ApiError::InternalError("Created virtual library could not be reloaded".into())
        })?;
    Ok(build_virtual_library_dto(&library, config, None))
}

async fn reload_created_smart_collection_dto(
    state: &ApiState,
    collection_id: i64,
) -> ApiResult<VirtualLibraryDto> {
    let created = emby_db::repo::smart_collections::get_by_collection_id(&state.db, collection_id)
        .await?
        .ok_or_else(|| {
            ApiError::InternalError("Created smart collection could not be reloaded".into())
        })?;
    let primary_tag = collection_primary_image_tags(state, &[collection_id])
        .await?
        .remove(&collection_id);
    build_smart_collection_dto(&created, primary_tag)
}

async fn adopt_existing_smart_collection_target(
    state: &ApiState,
    adopt_id: i64,
    name: &str,
    collection_type: &str,
    config: &VirtualLibraryConfig,
    config_json: &Value,
    overview: Option<&str>,
) -> ApiResult<VirtualLibraryDto> {
    let _sync_guard = lock_smart_collection_sync(adopt_id).await;
    let ordered_version_ids =
        evaluate_smart_collection_matched_ids(&state.inner, adopt_id, collection_type, config)
            .await?;
    let (overview_val, update_overview) = resolve_overview_update(overview);
    emby_db::repo::smart_collections::create_adopted_atomic(
        &state.db,
        adopt_id,
        name,
        overview_val,
        update_overview,
        collection_type,
        config_json,
        &ordered_version_ids,
    )
    .await?;
    state
        .media_cache
        .cache_media_resource_kind(adopt_id, MediaResourceKind::Collection);
    state.media_cache.invalidate_media_read_cache().await;

    reload_created_smart_collection_dto(state, adopt_id).await
}

async fn create_smart_collection_target(
    state: &ApiState,
    name: &str,
    collection_type: &str,
    config: &VirtualLibraryConfig,
    overview: Option<&str>,
    adopt_collection_id: Option<i64>,
) -> ApiResult<VirtualLibraryDto> {
    let config_json = serde_json::to_value(config).map_err(|error| {
        ApiError::InternalError(format!(
            "Failed to serialize smart collection config: {error}"
        ))
    })?;
    if let Some(adopt_id) = adopt_collection_id {
        return adopt_existing_smart_collection_target(
            state,
            adopt_id,
            name,
            collection_type,
            config,
            &config_json,
            overview,
        )
        .await;
    }

    let collection_id = emby_db::repo::collections::insert(&state.db, name, None, true).await?;
    state
        .media_cache
        .cache_media_resource_kind(collection_id, MediaResourceKind::Collection);
    let sync_guard = lock_smart_collection_sync(collection_id).await;

    let init_result: ApiResult<()> = async {
        if let Some(ov) = overview.map(str::trim).filter(|s| !s.is_empty()) {
            emby_db::repo::collections::update_manual_metadata(
                &state.db,
                collection_id,
                None,
                Some(ov),
                true,
                None,
                None,
            )
            .await?;
        }
        emby_db::repo::smart_collections::upsert(
            &state.db,
            collection_id,
            collection_type,
            &config_json,
            0,
            None,
        )
        .await?;
        let _ = sync_smart_collection_members_locked(
            state,
            collection_id,
            collection_type,
            config,
            &sync_guard,
        )
        .await?;
        Ok(())
    }
    .await;

    if let Err(error) = init_result {
        let _ = emby_db::repo::collections::delete(&state.db, collection_id).await;
        state
            .media_cache
            .invalidate_media_resource_kind(collection_id);
        state.media_cache.invalidate_media_read_cache().await;
        return Err(error);
    }

    reload_created_smart_collection_dto(state, collection_id).await
}

async fn convert_virtual_library(
    state: &ApiState,
    source_id: i64,
    name: &str,
    collection_type: &str,
    config: &VirtualLibraryConfig,
    overview: Option<&str>,
    adopt_id: Option<i64>,
) -> ApiResult<VirtualLibraryDto> {
    let destination = match adopt_id {
        Some(id) => CollectionDestination::Adopt(id),
        None => CollectionDestination::reserve(&state.db).await?,
    };
    let id = destination.id();
    let _sync_guard = lock_smart_collection_sync(id).await;
    let ordered_version_ids =
        evaluate_smart_collection_matched_ids(&state.inner, id, collection_type, config).await?;
    let config =
        serde_json::to_value(config).map_err(|error| ApiError::InternalError(error.to_string()))?;
    let (overview, update_overview) = resolve_overview_update(overview);
    let deleted = LibraryAdminService::new(&state.db)
        .convert(
            source_id,
            destination,
            CollectionRule {
                name,
                overview,
                update_overview,
                collection_type,
                config: &config,
                ordered_version_ids: &ordered_version_ids,
            },
        )
        .await?;
    state
        .media_cache
        .cache_media_resource_kind(id, MediaResourceKind::Collection);
    state.library_removed(deleted).await;
    reload_created_smart_collection_dto(state, id).await
}

async fn delete_smart_collection_target_locked(
    state: &ApiState,
    collection_id: i64,
    _guard: &tokio::sync::OwnedMutexGuard<()>,
) -> ApiResult<()> {
    let removed_images = emby_db::repo::collections::delete(&state.db, collection_id).await?;
    state
        .media_cache
        .invalidate_media_resource_kind(collection_id);
    emby_app::image_store::remove_unreferenced_image_paths(state, &removed_images).await;
    state.media_cache.invalidate_media_read_cache().await;
    Ok(())
}

async fn update_virtual_library_in_place(
    state: &ApiState,
    existing: &LibraryRow,
    name: &str,
    collection_type: &str,
    config: &VirtualLibraryConfig,
) -> ApiResult<VirtualLibraryDto> {
    let pool = &state.db;
    let reloaded = emby_db::repo::libraries::update_virtual_library(
        pool,
        existing.id,
        name,
        collection_type,
        config,
    )
    .await?;
    state.invalidate_all_visible_library_ids().await;
    state.media_cache.invalidate_media_read_cache().await;
    let primary_tag = library_primary_image_tags(pool, &[reloaded.id])
        .await?
        .remove(&reloaded.id);
    Ok(build_virtual_library_dto(&reloaded, config, primary_tag))
}

async fn update_smart_collection_in_place(
    state: &ApiState,
    collection_id: i64,
    id_str: &str,
    name: &str,
    collection_type: &str,
    config: &VirtualLibraryConfig,
    overview: Option<&str>,
) -> ApiResult<VirtualLibraryDto> {
    let sync_guard = lock_smart_collection_sync(collection_id).await;
    let existing = emby_db::repo::smart_collections::get_by_collection_id(&state.db, collection_id)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("Smart collection {id_str} not found")))?;
    parse_smart_collection_config(&existing.config)?;
    let config_json = serde_json::to_value(config).map_err(|error| {
        ApiError::InternalError(format!(
            "Failed to serialize smart collection config: {error}"
        ))
    })?;
    let (overview_val, update_overview) = resolve_overview_update(overview);
    emby_db::repo::collections::update_manual_metadata(
        &state.db,
        collection_id,
        Some(name),
        overview_val,
        update_overview,
        None,
        Some(true),
    )
    .await?;
    emby_db::repo::smart_collections::upsert(
        &state.db,
        collection_id,
        collection_type,
        &config_json,
        existing.matched_count,
        existing.last_synced_at,
    )
    .await?;
    let _ = sync_smart_collection_members_locked(
        state,
        collection_id,
        collection_type,
        config,
        &sync_guard,
    )
    .await?;

    let reloaded = emby_db::repo::smart_collections::get_by_collection_id(&state.db, collection_id)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("Smart collection {id_str} not found")))?;
    let primary_tag = collection_primary_image_tags(state, &[collection_id])
        .await?
        .remove(&collection_id);
    build_smart_collection_dto(&reloaded, primary_tag)
}

async fn list_virtual_libraries(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<Json<VirtualLibraryListResponse>> {
    let pool = &state.db;
    require_admin(&auth)?;
    let mut libs = Vec::new();
    for library in emby_db::repo::libraries::get_all(pool).await? {
        if let Some(rule) = library.virtual_library_config()?
            && rule.mode != VirtualLibraryMode::ExternalList
        {
            libs.push((library, rule));
        }
    }
    let lib_ids: Vec<_> = libs.iter().map(|(lib, _)| lib.id).collect();
    let mut lib_primary_tags = library_primary_image_tags(pool, &lib_ids).await?;

    let smart_cols = emby_db::repo::smart_collections::list_all(pool).await?;
    let col_ids: Vec<i64> = smart_cols.iter().map(|row| row.collection_id).collect();
    let mut col_primary_tags = collection_primary_image_tags(&state, &col_ids).await?;

    let mut items: Vec<VirtualLibraryDto> = Vec::with_capacity(libs.len() + smart_cols.len());
    for (lib, config) in &libs {
        items.push(build_virtual_library_dto(
            lib,
            config,
            lib_primary_tags.remove(&lib.id),
        ));
    }
    for row in &smart_cols {
        items.push(build_smart_collection_dto(
            row,
            col_primary_tags.remove(&row.collection_id),
        )?);
    }
    Ok(Json(VirtualLibraryListResponse { items }))
}

fn resolve_create_output_mode(
    requested: Option<VirtualOutputModeDto>,
    adopt_collection_id: Option<&str>,
) -> VirtualOutputModeDto {
    requested.unwrap_or_else(|| {
        if adopt_collection_id.is_some_and(|raw| !raw.trim().is_empty()) {
            VirtualOutputModeDto::Collection
        } else {
            VirtualOutputModeDto::VirtualLibrary
        }
    })
}

fn resolve_update_output_mode(
    requested: Option<VirtualOutputModeDto>,
    existing: &ExistingRuleTarget,
) -> VirtualOutputModeDto {
    requested.unwrap_or(match existing {
        ExistingRuleTarget::VirtualLibrary(_) => VirtualOutputModeDto::VirtualLibrary,
        ExistingRuleTarget::SmartCollection(_) => VirtualOutputModeDto::Collection,
    })
}

async fn create_virtual_library(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Json(body): Json<UpsertVirtualLibraryRequest>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    let output_mode =
        resolve_create_output_mode(body.output_mode, body.adopt_collection_id.as_deref());
    let (name, collection_type, config) =
        validate_upsert_fields(&body.name, &body.collection_type, &body.config)?;
    validate_output_mode_config(output_mode, &config)?;
    validate_source_libraries(&state.db, &config.source_library_ids).await?;

    match output_mode {
        VirtualOutputModeDto::VirtualLibrary => {
            let dto =
                create_virtual_library_target(&state, &name, &collection_type, &config).await?;
            Ok((StatusCode::OK, Json(dto)))
        }
        VirtualOutputModeDto::Collection => {
            let adopt_id = parse_optional_adopt_collection_id(body.adopt_collection_id.as_deref())?;
            let dto = create_smart_collection_target(
                &state,
                &name,
                &collection_type,
                &config,
                body.overview.as_deref(),
                adopt_id,
            )
            .await?;
            Ok((StatusCode::CREATED, Json(dto)))
        }
    }
}

async fn update_virtual_library(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id_str): Path<String>,
    Json(body): Json<UpsertVirtualLibraryRequest>,
) -> ApiResult<Json<VirtualLibraryDto>> {
    require_admin(&auth)?;
    let existing = load_existing_rule_target(&state, &id_str).await?;
    let output_mode = resolve_update_output_mode(body.output_mode, &existing);
    let (name, collection_type, config) =
        validate_upsert_fields(&body.name, &body.collection_type, &body.config)?;
    if let ExistingRuleTarget::VirtualLibrary(ref lib) = existing
        && lib
            .virtual_library_config()?
            .is_some_and(|cfg| cfg.mode == VirtualLibraryMode::ExternalList)
    {
        return Err(ApiError::ValidationError(
            "外部榜单驱动的虚拟媒体库请通过 /Linlang/ExternalLists 接口管理".into(),
        ));
    }
    validate_output_mode_config(output_mode, &config)?;
    validate_source_libraries(&state.db, &config.source_library_ids).await?;

    let dto = match (existing, output_mode) {
        (ExistingRuleTarget::VirtualLibrary(lib), VirtualOutputModeDto::VirtualLibrary) => {
            update_virtual_library_in_place(&state, &lib, &name, &collection_type, &config).await?
        }
        (ExistingRuleTarget::SmartCollection(sc), VirtualOutputModeDto::Collection) => {
            update_smart_collection_in_place(
                &state,
                sc.collection_id,
                &id_str,
                &name,
                &collection_type,
                &config,
                body.overview.as_deref(),
            )
            .await?
        }
        (ExistingRuleTarget::VirtualLibrary(lib), VirtualOutputModeDto::Collection) => {
            let adopt_id = parse_optional_adopt_collection_id(body.adopt_collection_id.as_deref())?;
            convert_virtual_library(
                &state,
                lib.id,
                &name,
                &collection_type,
                &config,
                body.overview.as_deref(),
                adopt_id,
            )
            .await?
        }
        (ExistingRuleTarget::SmartCollection(sc), VirtualOutputModeDto::VirtualLibrary) => {
            let sync_guard = lock_smart_collection_sync(sc.collection_id).await;
            let created =
                create_virtual_library_target(&state, &name, &collection_type, &config).await?;
            delete_smart_collection_target_locked(&state, sc.collection_id, &sync_guard).await?;
            created
        }
    };
    Ok(Json(dto))
}

async fn delete_virtual_library(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id_str): Path<String>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    let existing = load_existing_rule_target(&state, &id_str).await?;
    match existing {
        ExistingRuleTarget::VirtualLibrary(lib) => {
            let deleted = LibraryAdminService::new(&state.db)
                .delete(lib.id, LibraryDeleteIntent::VirtualLibrary)
                .await?;
            state.library_removed(deleted).await;
        }
        ExistingRuleTarget::SmartCollection(sc) => {
            let sync_guard = lock_smart_collection_sync(sc.collection_id).await;
            delete_smart_collection_target_locked(&state, sc.collection_id, &sync_guard).await?;
        }
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn sync_smart_collection_handler(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id_str): Path<String>,
) -> ApiResult<Json<SmartCollectionSyncResponse>> {
    require_admin(&auth)?;
    let existing = load_existing_rule_target(&state, &id_str).await?;
    let sc = match existing {
        ExistingRuleTarget::VirtualLibrary(_) => {
            return Err(ApiError::ValidationError(
                "虚拟媒体库在读取时实时计算，无需手动同步；仅智能合集（BoxSet）支持手动同步".into(),
            ));
        }
        ExistingRuleTarget::SmartCollection(sc) => sc,
    };

    let sync_guard = lock_smart_collection_sync(sc.collection_id).await;
    let current =
        emby_db::repo::smart_collections::get_by_collection_id(&state.db, sc.collection_id)
            .await?
            .ok_or_else(|| ApiError::NotFound(format!("Smart collection {id_str} not found")))?;
    let config = parse_smart_collection_config(&current.config)?;
    let synced_items = sync_smart_collection_members_locked(
        &state,
        current.collection_id,
        &current.collection_type,
        &config,
        &sync_guard,
    )
    .await?;

    let updated =
        emby_db::repo::smart_collections::get_by_collection_id(&state.db, sc.collection_id)
            .await?
            .ok_or_else(|| ApiError::NotFound(format!("Smart collection {id_str} not found")))?;
    let primary_tag = collection_primary_image_tags(&state, &[updated.collection_id])
        .await?
        .remove(&updated.collection_id);
    let item = build_smart_collection_dto(&updated, primary_tag)?;
    Ok(Json(SmartCollectionSyncResponse { item, synced_items }))
}

async fn get_virtual_library_templates(
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<Json<VirtualLibraryTemplatesResponse>> {
    require_admin(&auth)?;
    let items = builtin_templates()
        .into_iter()
        .map(|tpl| VirtualLibraryTemplateDto {
            id: tpl.id,
            name: tpl.name,
            description: tpl.description,
            collection_type: tpl.collection_type,
            config: config_to_dto(&tpl.config),
        })
        .collect();
    Ok(Json(VirtualLibraryTemplatesResponse { items }))
}

async fn preview_virtual_library(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Json(body): Json<VirtualLibraryPreviewRequest>,
) -> ApiResult<Json<VirtualLibraryPreviewResponse>> {
    let pool = &state.db;
    require_admin(&auth)?;
    let raw_type = body.collection_type.trim().to_ascii_lowercase();
    let collection_type = if raw_type.is_empty() {
        "mixed".to_owned()
    } else {
        raw_type
    };
    if !VirtualLibraryConfig::is_valid_collection_type(&collection_type) {
        return Err(ApiError::ValidationError(
            "CollectionType 仅支持 movies、tvshows 或 mixed".into(),
        ));
    }
    let config = dto_to_config(&body.config).map_err(ApiError::ValidationError)?;
    if config.mode == VirtualLibraryMode::ExternalList || config.external_list_id.is_some() {
        return Err(ApiError::ValidationError(
            "外部榜单驱动的虚拟媒体库请通过 /Linlang/ExternalLists 接口管理".into(),
        ));
    }
    validate_source_libraries(pool, &config.source_library_ids).await?;

    let access = UserAccessContext::load(state.catalog_access(), auth.user_id).await?;
    let limit = body
        .limit
        .unwrap_or(DEFAULT_PREVIEW_LIMIT)
        .clamp(0, MAX_PREVIEW_LIMIT);
    let mut query = ItemQuery {
        user_id: Some(auth.user_id),
        start_index: 0,
        limit: Some(limit),
        collapse_media_versions: true,
        skip_total_count: false,
        ..Default::default()
    };
    access.apply_to_item_query(&mut query);
    apply_virtual_library_config_to_item_query(
        pool,
        0,
        &collection_type,
        &config,
        &access,
        Some(auth.user_id),
        &mut query,
        false,
        false,
    )
    .await?;

    let result = emby_db::repo::items::query_items(pool, &query).await?;
    let items = result
        .items
        .into_iter()
        .map(|row| {
            let run_time_minutes = row
                .media_source_run_time_ticks
                .or(row.run_time_ticks)
                .filter(|&ticks| ticks > 0)
                .map(|ticks| ((ticks + TICKS_PER_MINUTE / 2) / TICKS_PER_MINUTE) as i32);
            let primary_image_tag = row
                .image_tags
                .get("Primary")
                .and_then(Value::as_str)
                .map(str::to_owned);
            VirtualLibraryPreviewItem {
                id: row.id.to_string(),
                name: row.name,
                r#type: row.r#type,
                production_year: row.production_year,
                community_rating: row.community_rating,
                run_time_minutes,
                primary_image_tag,
            }
        })
        .collect();
    Ok(Json(VirtualLibraryPreviewResponse {
        total_record_count: result.total_count,
        items,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn virtual_enum_values_round_trip_with_persisted_names()
    -> Result<(), Box<dyn std::error::Error>> {
        for (field, variants) in [
            ("Mode", &["rules", "taste_recommend", "external_list"][..]),
            ("Resolution", &["any", "4k", "hd"]),
            ("HdrMode", &["any", "hdr", "dolby_vision", "hdr10"]),
            ("WatchedFilter", &["any", "played", "unplayed", "favorite"]),
            ("RandomPickEvery", &["none", "day", "week"]),
        ] {
            for variant in variants {
                let dto: VirtualLibraryConfigDto =
                    serde_json::from_value(json!({(field): variant}))?;
                let config = dto_to_config(&dto)?;
                assert_eq!(serde_json::to_value(&config)?[field], *variant, "{field}");
                assert_eq!(
                    serde_json::to_value(config_to_dto(&config))?[field],
                    *variant,
                    "{field}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn dto_round_trip_and_id_validation_work() -> Result<(), String> {
        let dto = VirtualLibraryConfigDto {
            mode: VirtualLibraryModeDto::TasteRecommend,
            source_library_ids: vec!["10".into(), " 20 ".into()],
            genres: vec!["Sci-Fi".into()],
            resolution: VirtualResolutionFilterDto::Uhd4k,
            hdr_mode: VirtualHdrFilterDto::DolbyVision,
            watched_filter: VirtualWatchedFilterDto::Unplayed,
            random_pick_every: VirtualRandomPickEveryDto::Day,
            max_items: Some(15),
            pinned_item_ids: vec!["100".into()],
            ..Default::default()
        };
        let core = dto_to_config(&dto)?;
        assert_eq!(core.source_library_ids, vec![10, 20]);
        assert_eq!(core.pinned_item_ids, vec![100]);
        assert_eq!(core.max_items, Some(15));
        let back = config_to_dto(&core);
        assert_eq!(back.source_library_ids, vec!["10", "20"]);
        assert_eq!(back.pinned_item_ids, vec!["100"]);
        assert_eq!(back.resolution, VirtualResolutionFilterDto::Uhd4k);

        let invalid = VirtualLibraryConfigDto {
            pinned_item_ids: vec!["0".into()],
            ..Default::default()
        };
        assert!(dto_to_config(&invalid).is_err());

        let invalid_source = VirtualLibraryConfigDto {
            source_library_ids: vec!["abc".into()],
            ..Default::default()
        };
        assert!(dto_to_config(&invalid_source).is_err());
        Ok(())
    }

    #[test]
    fn smart_collection_validation_rejects_per_user_and_external_modes() {
        let base_rule = VirtualLibraryConfig::default();
        assert!(validate_output_mode_config(VirtualOutputModeDto::Collection, &base_rule).is_ok());
        assert!(
            validate_output_mode_config(VirtualOutputModeDto::VirtualLibrary, &base_rule).is_ok()
        );

        let external = VirtualLibraryConfig {
            mode: VirtualLibraryMode::ExternalList,
            external_list_id: Some(1),
            ..Default::default()
        };
        assert!(
            validate_output_mode_config(VirtualOutputModeDto::VirtualLibrary, &external).is_err()
        );
        assert!(validate_output_mode_config(VirtualOutputModeDto::Collection, &external).is_err());

        let taste = VirtualLibraryConfig {
            mode: VirtualLibraryMode::TasteRecommend,
            ..Default::default()
        };
        assert!(validate_output_mode_config(VirtualOutputModeDto::VirtualLibrary, &taste).is_ok());
        assert!(validate_output_mode_config(VirtualOutputModeDto::Collection, &taste).is_err());

        for watched in [
            VirtualWatchedFilter::Unplayed,
            VirtualWatchedFilter::Played,
            VirtualWatchedFilter::Favorite,
        ] {
            let cfg = VirtualLibraryConfig {
                watched_filter: watched,
                ..Default::default()
            };
            assert!(
                validate_output_mode_config(VirtualOutputModeDto::VirtualLibrary, &cfg).is_ok()
            );
            assert!(validate_output_mode_config(VirtualOutputModeDto::Collection, &cfg).is_err());
        }
    }

    #[test]
    fn external_ids_round_trip_canonicalize_and_reject_malformed_tokens() -> Result<(), String> {
        let dto = VirtualLibraryConfigDto {
            external_ids: vec![
                "tt0029583".into(),
                "IMDB:TT0111161, 441705; tmdb:278".into(),
                "tvdb:199360".into(),
                "   ".into(),
            ],
            ..Default::default()
        };
        let core = dto_to_config(&dto)?;
        assert_eq!(
            core.external_ids,
            vec![
                "imdb:tt0029583",
                "imdb:tt0111161",
                "tmdb:441705",
                "tmdb:278",
                "tvdb:199360",
            ]
        );
        let back = config_to_dto(&core);
        assert_eq!(back.external_ids, core.external_ids);

        for bad in ["not-an-id", "imdb:xyz", "tmdb:0", "tvdb:abc", "foo:123"] {
            let invalid = VirtualLibraryConfigDto {
                external_ids: vec!["tt0029583".into(), bad.into()],
                ..Default::default()
            };
            let err = dto_to_config(&invalid).expect_err("malformed external id must fail");
            assert!(
                err.contains("无效的外部 ID"),
                "unexpected validation message for {bad}: {err}"
            );
        }

        // Exactly 250 unique normalized IDs (even with duplicates) succeeds; 251 fails.
        let mut exactly_250: Vec<String> = (1..=250).map(|n| format!("tmdb:{n}")).collect();
        exactly_250.push("1".into()); // duplicate of tmdb:1
        let ok_250 = VirtualLibraryConfigDto {
            external_ids: exactly_250,
            ..Default::default()
        };
        assert_eq!(dto_to_config(&ok_250)?.external_ids.len(), 250);

        let over_250 = VirtualLibraryConfigDto {
            external_ids: (1..=251).map(|n| format!("tmdb:{n}")).collect(),
            ..Default::default()
        };
        let cap_err = dto_to_config(&over_250).expect_err("251 unique external ids must fail");
        assert_eq!(cap_err, "指定外部 ID 数量不能超过 250 个");
        Ok(())
    }

    #[test]
    fn output_mode_defaults_preserve_existing_target_on_update_and_infer_adoption_on_create() {
        assert_eq!(
            resolve_create_output_mode(None, None),
            VirtualOutputModeDto::VirtualLibrary
        );
        assert_eq!(
            resolve_create_output_mode(None, Some("   ")),
            VirtualOutputModeDto::VirtualLibrary
        );
        assert_eq!(
            resolve_create_output_mode(None, Some("42")),
            VirtualOutputModeDto::Collection
        );
        assert_eq!(
            resolve_create_output_mode(Some(VirtualOutputModeDto::VirtualLibrary), Some("42")),
            VirtualOutputModeDto::VirtualLibrary
        );

        let now = chrono::Utc::now();
        let sc_target = ExistingRuleTarget::SmartCollection(SmartCollectionRow {
            collection_id: 42,
            name: "合集".into(),
            overview: None,
            collection_type: "movies".into(),
            config: json!({}),
            matched_count: 0,
            last_synced_at: None,
            created_at: now,
            updated_at: now,
        });
        assert_eq!(
            resolve_update_output_mode(None, &sc_target),
            VirtualOutputModeDto::Collection
        );
        assert_eq!(
            resolve_update_output_mode(Some(VirtualOutputModeDto::VirtualLibrary), &sc_target),
            VirtualOutputModeDto::VirtualLibrary
        );

        let vl_target = ExistingRuleTarget::VirtualLibrary(LibraryRow {
            id: 10,
            name: "虚拟库".into(),
            r#type: "movies".into(),
            paths: json!([]),
            options: json!({}),
            created_at: now,
            last_scan_at: None,
        });
        assert_eq!(
            resolve_update_output_mode(None, &vl_target),
            VirtualOutputModeDto::VirtualLibrary
        );
    }

    #[test]
    fn overview_and_adopt_collection_id_helpers_handle_edge_cases() {
        assert_eq!(resolve_overview_update(None), (None, false));
        assert_eq!(resolve_overview_update(Some("   ")), (None, true));
        assert_eq!(
            resolve_overview_update(Some("  经典科幻合集  ")),
            (Some("经典科幻合集"), true)
        );

        assert_eq!(parse_optional_adopt_collection_id(None).unwrap(), None);
        assert_eq!(
            parse_optional_adopt_collection_id(Some("  ")).unwrap(),
            None
        );
        assert_eq!(
            parse_optional_adopt_collection_id(Some(" 42 ")).unwrap(),
            Some(42)
        );
        assert!(parse_optional_adopt_collection_id(Some("0")).is_err());
        assert!(parse_optional_adopt_collection_id(Some("-5")).is_err());
        assert!(parse_optional_adopt_collection_id(Some("abc")).is_err());
    }
}
