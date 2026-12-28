//! Admin CRUD, sync and presets for external lists.

mod admin;
use admin::*;
use std::collections::{HashMap, HashSet};

use crate::access::require_admin;
use crate::catalog::rules::{
    parse_optional_adopt_collection_id, parse_positive_ids, resolve_overview_update,
};
use crate::error::{ApiError, ApiResult};
use crate::middleware::auth::AuthenticatedUser;
use crate::state::ApiState;
use axum::{
    Json, Router,
    extract::{Extension, Path, Query, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post, put},
};
use emby_app::external_lists::{normalize_trakt_list_source, validate_trakt_chart_collection_type};
use emby_catalog::library_admin::validate_source_libraries;
use emby_catalog::presentation::emby_date;
use emby_core::{state::MediaResourceKind, virtual_library::VirtualLibraryConfig};
use emby_db::{
    models::ExternalListRow,
    repo::external_lists::{NewExternalList, UpdateExternalList},
};
use emby_dto::admin::{
    CreateExternalListRequest, ExternalListDto, ExternalListListResponse,
    ExternalListOutputModeDto, ExternalListPresetDto, ExternalListPresetsResponse,
    ExternalListProviderDto, ExternalListSyncResponse, UpdateExternalListRequest,
};
use serde::Deserialize;

const MAX_PINNED_ITEMS: usize = 100;
const MAX_ITEMS_CAP: i32 = 500;
const MAX_REFRESH_HOURS: i32 = 720;

pub fn router() -> Router<ApiState> {
    Router::new()
        .route(
            "/Linlang/ExternalLists",
            get(list_external_lists).post(create_external_list),
        )
        .route(
            "/Linlang/ExternalLists/Presets",
            get(get_external_list_presets),
        )
        .route(
            "/Linlang/ExternalLists/{id}",
            put(update_external_list).delete(delete_external_list),
        )
        .route(
            "/Linlang/ExternalLists/{id}/Sync",
            post(sync_external_list_handler),
        )
}

#[cfg(test)]
mod tests;
