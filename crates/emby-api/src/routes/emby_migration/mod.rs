//! Administrator HTTP endpoints for importing an Emby server.

use crate::error::ApiResult;
use axum::{
    Json, Router,
    extract::{Extension, Path, State},
    http::StatusCode,
    routing::{delete, post},
};
use emby_app::emby_migration;
use emby_dto::admin::{
    EmbyImportAccepted, EmbyImportJob, EmbyMigrationPreview, EmbyMigrationPreviewRequest,
    EmbyMigrationRequest,
};
use uuid::Uuid;

use crate::{access::require_admin, middleware::auth::AuthenticatedUser};
use emby_app::emby_migration::MigrationService;

#[cfg(test)]
mod tests;

pub fn router() -> Router<MigrationService> {
    Router::new()
        .route("/Linlang/Import/Emby/Preview", post(preview))
        .route("/Linlang/Import/Emby", post(import).get(list_jobs))
        .route("/Linlang/Import/Emby/{id}", delete(delete_job))
        .route("/Linlang/Import/Emby/{id}/Cancel", post(cancel_job))
}

async fn preview(
    State(state): State<MigrationService>,
    Extension(auth): Extension<AuthenticatedUser>,
    Json(request): Json<EmbyMigrationPreviewRequest>,
) -> ApiResult<Json<EmbyMigrationPreview>> {
    require_admin(&auth)?;
    emby_migration::preview_source(&state, request)
        .await
        .map(Json)
        .map_err(Into::into)
}

async fn import(
    State(state): State<MigrationService>,
    Extension(auth): Extension<AuthenticatedUser>,
    Json(request): Json<EmbyMigrationRequest>,
) -> ApiResult<(StatusCode, Json<EmbyImportAccepted>)> {
    require_admin(&auth)?;
    let accepted = emby_migration::start_import_job(&state, request).await?;
    Ok((StatusCode::ACCEPTED, Json(accepted)))
}

async fn cancel_job(
    State(state): State<MigrationService>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(job_id): Path<Uuid>,
) -> ApiResult<(StatusCode, Json<EmbyImportAccepted>)> {
    require_admin(&auth)?;
    let accepted = emby_migration::cancel_import_job(&state, job_id).await?;
    Ok((StatusCode::ACCEPTED, Json(accepted)))
}

async fn list_jobs(
    State(state): State<MigrationService>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<Json<Vec<EmbyImportJob>>> {
    require_admin(&auth)?;
    emby_migration::list_import_jobs(&state)
        .await
        .map(Json)
        .map_err(Into::into)
}

async fn delete_job(
    State(state): State<MigrationService>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(job_id): Path<Uuid>,
) -> ApiResult<StatusCode> {
    require_admin(&auth)?;
    emby_migration::delete_import_job(&state, job_id).await?;
    Ok(StatusCode::NO_CONTENT)
}
