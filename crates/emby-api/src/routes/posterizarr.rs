use crate::error::ApiResult;
use axum::{
    Json, Router,
    extract::{Extension, State},
    routing::{get, post},
};
use emby_dto::admin::{
    PosterizarrConfigView, PosterizarrLogEntry, PosterizarrTestRequest, PosterizarrTestResult,
    UpdatePosterizarrConfigPayload,
};

use crate::{access::require_admin, middleware::auth::AuthenticatedUser};

use emby_app::posterizarr::PosterizarrAdmin;
pub fn router() -> Router<PosterizarrAdmin> {
    Router::new()
        .route(
            "/Linlang/Posterizarr/Config",
            get(get_config).post(update_config),
        )
        .route("/Linlang/Posterizarr/Test", post(test_connection))
        .route("/Linlang/Posterizarr/Logs", get(logs))
}

async fn get_config(
    State(state): State<PosterizarrAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<Json<PosterizarrConfigView>> {
    require_admin(&auth)?;
    Ok(Json(state.config().await?))
}

async fn update_config(
    State(state): State<PosterizarrAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    Json(patch): Json<UpdatePosterizarrConfigPayload>,
) -> ApiResult<Json<PosterizarrConfigView>> {
    require_admin(&auth)?;
    Ok(Json(state.update(patch).await?))
}

async fn test_connection(
    State(state): State<PosterizarrAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    Json(request): Json<PosterizarrTestRequest>,
) -> ApiResult<Json<PosterizarrTestResult>> {
    require_admin(&auth)?;
    Ok(Json(state.test(&request).await?))
}

async fn logs(
    State(state): State<PosterizarrAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<Json<Vec<PosterizarrLogEntry>>> {
    require_admin(&auth)?;
    Ok(Json(state.logs().await?))
}
