//! Admin CRUD, sync and presets for external lists.

use std::collections::{HashMap, HashSet};

use super::rules::{
    parse_optional_adopt_collection_id, parse_positive_ids, resolve_overview_update,
};
use crate::error::{AppError, AppResult};

use super::LibraryAdmin;

use crate::external_lists::{normalize_trakt_list_source, validate_trakt_chart_collection_type};
use emby_catalog::presentation::emby_date;
use emby_core::virtual_library::VirtualLibraryConfig;
use emby_db::models::ExternalListRow;
use emby_dto::admin::{
    CreateExternalListRequest, ExternalListDto, ExternalListListResponse,
    ExternalListOutputModeDto, ExternalListPresetDto, ExternalListPresetsResponse,
    ExternalListProviderDto, ExternalListSyncResponse, UpdateExternalListRequest,
};

const MAX_PINNED_ITEMS: usize = 100;
const MAX_ITEMS_CAP: i32 = 500;
const MAX_REFRESH_HOURS: i32 = 720;

use crate::external_lists::{ListAction, ListInput, execute};
use emby_dto::admin::ExternalListSourceScopeDto;

fn parse_external_list_id(raw: &str) -> AppResult<i64> {
    raw.trim()
        .parse::<i64>()
        .ok()
        .filter(|&id| id > 0)
        .ok_or_else(|| AppError::ValidationError(format!("Invalid external list ID: {raw}")))
}

pub(super) fn provider_to_str(provider: ExternalListProviderDto) -> &'static str {
    match provider {
        ExternalListProviderDto::Mdblist => "mdblist",
        ExternalListProviderDto::TmdbList => "tmdb_list",
        ExternalListProviderDto::TraktList => "trakt_list",
    }
}

pub(super) fn provider_from_str(raw: &str) -> AppResult<ExternalListProviderDto> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "mdblist" => Ok(ExternalListProviderDto::Mdblist),
        "tmdb_list" | "tmdb" => Ok(ExternalListProviderDto::TmdbList),
        "trakt_list" | "trakt" => Ok(ExternalListProviderDto::TraktList),
        other => Err(AppError::InternalError(format!(
            "Unsupported persisted external list provider: {other}"
        ))),
    }
}

fn output_mode_to_str(mode: ExternalListOutputModeDto) -> &'static str {
    match mode {
        ExternalListOutputModeDto::VirtualLibrary => "virtual_library",
        ExternalListOutputModeDto::Collection => "collection",
    }
}

fn output_mode_from_str(raw: &str) -> AppResult<ExternalListOutputModeDto> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "virtual_library" => Ok(ExternalListOutputModeDto::VirtualLibrary),
        "collection" => Ok(ExternalListOutputModeDto::Collection),
        other => Err(AppError::InternalError(format!(
            "Unsupported persisted external list output mode: {other}"
        ))),
    }
}

fn row_to_dto(row: ExternalListRow, overview: Option<String>) -> AppResult<ExternalListDto> {
    Ok(ExternalListDto {
        id: row.id.to_string(),
        name: row.name,
        provider: provider_from_str(&row.provider)?,
        source_url: row.source_url,
        source_list_id: row.source_list_id,
        output_mode: output_mode_from_str(&row.output_mode)?,
        target_library_id: row.target_library_id.map(|id| id.to_string()),
        target_collection_id: row.target_collection_id.map(|id| id.to_string()),
        overview,
        show_missing_items: row.show_missing_items,
        collection_type: row.collection_type,
        source_scope: if row.source_library_ids.is_none() {
            ExternalListSourceScopeDto::AllVisible
        } else {
            ExternalListSourceScopeDto::Selected
        },
        source_library_ids: row
            .source_library_ids
            .iter()
            .flatten()
            .map(ToString::to_string)
            .collect(),
        pinned_item_ids: row
            .pinned_item_ids
            .iter()
            .map(ToString::to_string)
            .collect(),
        max_items: row.max_items,
        auto_refresh_hours: row.auto_refresh_hours,
        enabled: row.enabled,
        last_synced_at: row.last_synced_at.map(emby_date),
        last_sync_status: row.last_sync_status,
        last_error: row.last_error,
        total_entries: row.total_entries,
        matched_entries: row.matched_entries,
        created_at: emby_date(row.created_at),
    })
}

async fn row_to_dto_with_overview(
    state: &LibraryAdmin,
    row: ExternalListRow,
) -> AppResult<ExternalListDto> {
    let overview = match row.target_collection_id {
        Some(col_id) => emby_db::repo::collections::get_by_id(&state.db, col_id)
            .await?
            .and_then(|col| col.overview),
        None => None,
    };
    row_to_dto(row, overview)
}

#[allow(clippy::too_many_arguments)]
fn validate_external_list_fields(
    raw_name: &str,
    provider: ExternalListProviderDto,
    raw_source_url: &str,
    raw_source_list_id: &str,
    show_missing_items: bool,
    raw_collection_type: &str,
    scope: ExternalListSourceScopeDto,
    raw_source_library_ids: &[String],
    raw_pinned_item_ids: &[String],
    raw_max_items: Option<i32>,
    raw_auto_refresh_hours: i32,
    enabled: bool,
) -> AppResult<ListInput> {
    let name = raw_name.trim();
    if name.is_empty() {
        return Err(AppError::ValidationError("外部片单名称不能为空".into()));
    }
    let collection_type = {
        let trimmed = raw_collection_type.trim().to_ascii_lowercase();
        if trimmed.is_empty() {
            "mixed".to_owned()
        } else {
            trimmed
        }
    };
    if !VirtualLibraryConfig::is_valid_collection_type(&collection_type) {
        return Err(AppError::ValidationError(
            "CollectionType 仅支持 movies、tvshows 或 mixed".into(),
        ));
    }

    let (source_url, source_list_id) = match provider {
        ExternalListProviderDto::Mdblist => {
            let normalized = crate::external_lists::normalize_mdblist_url(raw_source_url)
                .map_err(AppError::ValidationError)?;
            (normalized, raw_source_list_id.trim().to_owned())
        }
        ExternalListProviderDto::TmdbList => {
            let trimmed_id = raw_source_list_id.trim();
            let trimmed_url = raw_source_url.trim();
            if !trimmed_url.is_empty() {
                let _ = crate::external_lists::normalize_tmdb_list_id(trimmed_url)
                    .map_err(AppError::ValidationError)?;
            }
            let candidate = if !trimmed_id.is_empty() {
                trimmed_id
            } else {
                trimmed_url
            };
            let normalized_id = crate::external_lists::normalize_tmdb_list_id(candidate)
                .map_err(AppError::ValidationError)?;
            let stored_url = format!("https://www.themoviedb.org/list/{normalized_id}");
            (stored_url, normalized_id)
        }
        ExternalListProviderDto::TraktList => {
            let (canonical_url, canonical_id) =
                normalize_trakt_list_source(raw_source_url, raw_source_list_id)
                    .map_err(AppError::ValidationError)?;
            validate_trakt_chart_collection_type(&canonical_id, &collection_type)
                .map_err(AppError::ValidationError)?;
            (canonical_url, canonical_id)
        }
    };

    let mut source_library_ids = parse_positive_ids(raw_source_library_ids, "SourceLibraryIds")
        .map_err(AppError::ValidationError)?;
    source_library_ids.sort_unstable();
    source_library_ids.dedup();

    let source_library_ids = match scope {
        ExternalListSourceScopeDto::AllVisible if source_library_ids.is_empty() => None,
        ExternalListSourceScopeDto::AllVisible => {
            return Err(AppError::ValidationError(
                "全部可见库范围不能同时指定来源库".into(),
            ));
        }
        ExternalListSourceScopeDto::Selected => Some(source_library_ids),
    };
    let mut pinned_item_ids = parse_positive_ids(raw_pinned_item_ids, "PinnedItemIds")
        .map_err(AppError::ValidationError)?;
    let mut seen = HashSet::new();
    pinned_item_ids.retain(|id| seen.insert(*id));
    if pinned_item_ids.len() > MAX_PINNED_ITEMS {
        return Err(AppError::ValidationError(format!(
            "PinnedItemIds supports at most {MAX_PINNED_ITEMS} items"
        )));
    }
    let max_items = raw_max_items
        .filter(|&v| v > 0)
        .map(|v| v.clamp(1, MAX_ITEMS_CAP));
    let auto_refresh_hours = raw_auto_refresh_hours.clamp(0, MAX_REFRESH_HOURS);

    Ok(ListInput {
        name: name.to_owned(),
        provider: provider_to_str(provider),
        source_url,
        source_list_id,
        show_missing_items,
        collection_type,
        source_library_ids,
        pinned_item_ids,
        max_items,
        auto_refresh_hours,
        enabled,
    })
}

pub async fn list_external_lists(state: &LibraryAdmin) -> AppResult<ExternalListListResponse> {
    let rows = emby_db::repo::external_lists::get_all(&state.db).await?;
    let col_ids: Vec<i64> = rows
        .iter()
        .filter_map(|row| row.target_collection_id)
        .collect();
    let overviews_by_col: HashMap<i64, Option<String>> = if col_ids.is_empty() {
        HashMap::new()
    } else {
        emby_db::repo::collections::get_by_ids(&state.db, &col_ids)
            .await?
            .into_iter()
            .map(|col| (col.id, col.overview))
            .collect()
    };
    let items = rows
        .into_iter()
        .map(|row| {
            let overview = row
                .target_collection_id
                .and_then(|cid| overviews_by_col.get(&cid).cloned().flatten());
            row_to_dto(row, overview)
        })
        .collect::<AppResult<Vec<_>>>()?;
    Ok(ExternalListListResponse { items })
}

pub async fn create_external_list(
    state: &LibraryAdmin,
    body: CreateExternalListRequest,
) -> AppResult<ExternalListDto> {
    let input = validate_external_list_fields(
        &body.name,
        body.provider,
        &body.source_url,
        &body.source_list_id,
        body.show_missing_items,
        &body.collection_type,
        body.source_scope,
        &body.source_library_ids,
        &body.pinned_item_ids,
        body.max_items,
        body.auto_refresh_hours,
        body.enabled,
    )?;

    let adopt_col_id = if body.output_mode == ExternalListOutputModeDto::Collection {
        parse_optional_adopt_collection_id(body.adopt_collection_id.as_deref())?
    } else {
        None
    };

    let created = run_action(
        state,
        ListAction::Create {
            input,
            output_mode: output_mode_to_str(body.output_mode),
            adopt: adopt_col_id,
            overview: resolve_overview_update(body.overview.as_deref()),
            sync_now: body.sync_now,
        },
    )
    .await?
    .list;
    row_to_dto_with_overview(state, created).await
}

pub async fn update_external_list(
    state: &LibraryAdmin,
    id_str: String,
    body: UpdateExternalListRequest,
) -> AppResult<ExternalListDto> {
    let list_id = parse_external_list_id(&id_str)?;
    let input = validate_external_list_fields(
        &body.name,
        body.provider,
        &body.source_url,
        &body.source_list_id,
        body.show_missing_items,
        &body.collection_type,
        body.source_scope,
        &body.source_library_ids,
        &body.pinned_item_ids,
        body.max_items,
        body.auto_refresh_hours,
        body.enabled,
    )?;

    let updated = run_action(
        state,
        ListAction::Update {
            id: list_id,
            input,
            overview: resolve_overview_update(body.overview.as_deref()),
        },
    )
    .await?
    .list;
    row_to_dto_with_overview(state, updated).await
}

async fn run_action(
    state: &LibraryAdmin,
    action: ListAction<'_>,
) -> AppResult<crate::external_lists::ListOutcome> {
    execute(state, action)
        .await?
        .ok_or_else(|| AppError::ServiceUnavailable("External list operation cancelled".into()))
}

pub async fn delete_external_list(
    state: &LibraryAdmin,
    id_str: String,
    delete_target: bool,
) -> AppResult<()> {
    let list_id = parse_external_list_id(&id_str)?;
    run_action(
        state,
        ListAction::Delete {
            id: list_id,
            delete_target,
        },
    )
    .await?;
    Ok(())
}

pub async fn sync_external_list_handler(
    state: &LibraryAdmin,
    id_str: String,
) -> AppResult<ExternalListSyncResponse> {
    let list_id = parse_external_list_id(&id_str)?;
    let outcome = run_action(state, ListAction::Sync { id: list_id }).await?;
    Ok(ExternalListSyncResponse {
        list: row_to_dto_with_overview(state, outcome.list).await?,
        total_entries: outcome.total_entries,
        matched_entries: outcome.matched_entries,
        synced_collection_items: outcome.synced_collection_items,
    })
}

pub(super) fn trakt_builtin_presets() -> Vec<ExternalListPresetDto> {
    vec![
        ExternalListPresetDto {
            id: "trakt_trending_movies".to_owned(),
            name: "Trakt 全球实时热门电影".to_owned(),
            description: "Trakt 社区当前全球实时热播电影榜单".to_owned(),
            provider: ExternalListProviderDto::TraktList,
            source_url: "https://trakt.tv/movies/trending".to_owned(),
            source_list_id: "movies/trending".to_owned(),
            collection_type: "movies".to_owned(),
            show_missing_items: true,
        },
        ExternalListPresetDto {
            id: "trakt_trending_shows".to_owned(),
            name: "Trakt 全球实时热门剧集".to_owned(),
            description: "Trakt 社区当前全球实时追看剧集榜单".to_owned(),
            provider: ExternalListProviderDto::TraktList,
            source_url: "https://trakt.tv/shows/trending".to_owned(),
            source_list_id: "shows/trending".to_owned(),
            collection_type: "tvshows".to_owned(),
            show_missing_items: true,
        },
    ]
}

pub fn get_external_list_presets() -> AppResult<ExternalListPresetsResponse> {
    let mut items: Vec<ExternalListPresetDto> = crate::external_lists::builtin_presets()
        .into_iter()
        .map(|preset| {
            Ok(ExternalListPresetDto {
                id: preset.id.to_owned(),
                name: preset.name.to_owned(),
                description: preset.description.to_owned(),
                provider: provider_from_str(preset.provider)?,
                source_url: preset.source_url.to_owned(),
                source_list_id: preset.source_list_id.to_owned(),
                collection_type: preset.collection_type.to_owned(),
                show_missing_items: preset.show_missing_items,
            })
        })
        .collect::<AppResult<Vec<_>>>()?;
    items.extend(trakt_builtin_presets());
    Ok(ExternalListPresetsResponse { items })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trakt_provider_mapping_and_presets_are_consistent() {
        assert_eq!(
            provider_to_str(ExternalListProviderDto::TraktList),
            "trakt_list"
        );
        assert_eq!(
            provider_from_str("mdblist").unwrap(),
            ExternalListProviderDto::Mdblist
        );
        assert_eq!(
            provider_from_str("tmdb_list").unwrap(),
            ExternalListProviderDto::TmdbList
        );
        assert_eq!(
            provider_from_str("tmdb").unwrap(),
            ExternalListProviderDto::TmdbList
        );
        assert_eq!(
            provider_from_str("trakt_list").unwrap(),
            ExternalListProviderDto::TraktList
        );
        assert_eq!(
            provider_from_str("trakt").unwrap(),
            ExternalListProviderDto::TraktList
        );
        assert_eq!(
            provider_from_str("TRAKT_LIST").unwrap(),
            ExternalListProviderDto::TraktList
        );
        assert!(provider_from_str("").is_err());
        assert!(provider_from_str("unknown_provider").is_err());

        assert_eq!(
            output_mode_from_str("virtual_library").unwrap(),
            ExternalListOutputModeDto::VirtualLibrary
        );
        assert_eq!(
            output_mode_from_str("collection").unwrap(),
            ExternalListOutputModeDto::Collection
        );
        assert_eq!(
            output_mode_from_str("COLLECTION").unwrap(),
            ExternalListOutputModeDto::Collection
        );
        assert!(output_mode_from_str("").is_err());
        assert!(output_mode_from_str("unknown_mode").is_err());

        let presets = trakt_builtin_presets();
        assert_eq!(presets.len(), 2);
        assert_eq!(presets[0].id, "trakt_trending_movies");
        assert_eq!(presets[0].name, "Trakt 全球实时热门电影");
        assert_eq!(presets[0].source_url, "https://trakt.tv/movies/trending");
        assert_eq!(presets[0].collection_type, "movies");
        assert_eq!(presets[1].id, "trakt_trending_shows");
        assert_eq!(presets[1].name, "Trakt 全球实时热门剧集");
        assert_eq!(presets[1].source_url, "https://trakt.tv/shows/trending");
        assert_eq!(presets[1].collection_type, "tvshows");
    }
}
