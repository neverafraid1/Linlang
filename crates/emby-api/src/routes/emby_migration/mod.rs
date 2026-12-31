//! Administrator HTTP endpoints for importing an Emby server.

use crate::error::ApiResult;
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, State},
    http::StatusCode,
    routing::{delete, post},
};
use emby_app::emby_migration;
use emby_dto::admin::{
    EmbyImportAccepted, EmbyImportJob, EmbyMigrationPreview, EmbyMigrationPreviewRequest,
    EmbyMigrationRequest,
};
use uuid::Uuid;

use crate::access::AdminUser;
use emby_app::emby_migration::MigrationService;

#[cfg(test)]
mod tests;

pub fn router() -> Router<MigrationService> {
    Router::new()
        .route(
            "/Linlang/Import/Emby/Preview",
            post(preview).layer(DefaultBodyLimit::max(16 * 1024)),
        )
        .route(
            "/Linlang/Import/Emby",
            post(import)
                .layer(DefaultBodyLimit::max(512 * 1024))
                .get(list_jobs),
        )
        .route("/Linlang/Import/Emby/{id}", delete(delete_job))
        .route("/Linlang/Import/Emby/{id}/Cancel", post(cancel_job))
}

async fn preview(
    State(state): State<MigrationService>,
    _admin: AdminUser,
    Json(request): Json<EmbyMigrationPreviewRequest>,
) -> ApiResult<Json<EmbyMigrationPreview>> {
    emby_migration::preview_source(&state, request)
        .await
        .map(Json)
        .map_err(Into::into)
}

async fn import(
    State(state): State<MigrationService>,
    _admin: AdminUser,
    Json(request): Json<EmbyMigrationRequest>,
) -> ApiResult<(StatusCode, Json<EmbyImportAccepted>)> {
    let accepted = emby_migration::start_import_job(&state, request).await?;
    Ok((StatusCode::ACCEPTED, Json(accepted)))
}

async fn cancel_job(
    State(state): State<MigrationService>,
    _admin: AdminUser,
    Path(job_id): Path<Uuid>,
) -> ApiResult<(StatusCode, Json<EmbyImportAccepted>)> {
    let accepted = emby_migration::cancel_import_job(&state, job_id).await?;
    Ok((StatusCode::ACCEPTED, Json(accepted)))
}

#[derive(serde::Deserialize)]
struct HistoryQuery {
    #[serde(alias = "Cursor")]
    cursor: Option<Uuid>,
    #[serde(alias = "Limit")]
    limit: Option<u64>,
}

async fn list_jobs(
    State(state): State<MigrationService>,
    _admin: AdminUser,
    axum::extract::Query(query): axum::extract::Query<HistoryQuery>,
) -> ApiResult<Json<Vec<EmbyImportJob>>> {
    emby_migration::list_import_jobs_page(&state, query.cursor, query.limit.unwrap_or(100))
        .await
        .map(Json)
        .map_err(Into::into)
}

async fn delete_job(
    State(state): State<MigrationService>,
    _admin: AdminUser,
    Path(job_id): Path<Uuid>,
) -> ApiResult<StatusCode> {
    emby_migration::delete_import_job(&state, job_id).await?;
    Ok(StatusCode::NO_CONTENT)
}
