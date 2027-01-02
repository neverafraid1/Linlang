use crate::error::ApiResult;
use axum::{
    Json, Router,
    extract::State,
    middleware::from_fn,
    routing::{get, post},
};
use emby_dto::admin::{
    PosterizarrConfigView, PosterizarrLogEntry, PosterizarrTestRequest, PosterizarrTestResult,
    UpdatePosterizarrConfigPayload,
};

use crate::access::{AdminUser, require_admin_layer};

use emby_app::posterizarr::PosterizarrAdmin;
pub fn router() -> Router<PosterizarrAdmin> {
    Router::new()
        .route(
            "/Linlang/Posterizarr/Config",
            get(get_config).post(update_config),
        )
        .route("/Linlang/Posterizarr/Test", post(test_connection))
        .route("/Linlang/Posterizarr/Logs", get(logs))
        .route_layer(from_fn(require_admin_layer))
}

async fn get_config(
    State(state): State<PosterizarrAdmin>,
    _admin: AdminUser,
) -> ApiResult<Json<PosterizarrConfigView>> {
    Ok(Json(state.config().await?))
}

async fn update_config(
    State(state): State<PosterizarrAdmin>,
    _admin: AdminUser,
    Json(patch): Json<UpdatePosterizarrConfigPayload>,
) -> ApiResult<Json<PosterizarrConfigView>> {
    Ok(Json(state.update(patch).await?))
}

async fn test_connection(
    State(state): State<PosterizarrAdmin>,
    _admin: AdminUser,
    Json(request): Json<PosterizarrTestRequest>,
) -> ApiResult<Json<PosterizarrTestResult>> {
    Ok(Json(state.test(&request).await?))
}

async fn logs(
    State(state): State<PosterizarrAdmin>,
    _admin: AdminUser,
) -> ApiResult<Json<Vec<PosterizarrLogEntry>>> {
    Ok(Json(state.logs().await?))
}
