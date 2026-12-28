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

use crate::{middleware::auth::AuthenticatedUser, routes::access::require_admin, state::ApiState};

use std::sync::Arc;

#[derive(Clone)]
struct PosterizarrState {
    pool: emby_db::PgPool,
    settings: Arc<emby_app::runtime::RuntimeConfigStore>,
    service: Arc<emby_app::posterizarr::PosterizarrService>,
    update_lock: Arc<tokio::sync::Mutex<()>>,
}

impl axum::extract::FromRef<ApiState> for PosterizarrState {
    fn from_ref(state: &ApiState) -> Self {
        Self {
            pool: state.db.clone(),
            settings: state.runtime_config.clone(),
            service: state.posterizarr.clone(),
            update_lock: state.posterizarr_config_update_lock.clone(),
        }
    }
}

pub fn router() -> Router<ApiState> {
    Router::new()
        .route(
            "/Linlang/Posterizarr/Config",
            get(get_config).post(update_config),
        )
        .route("/Linlang/Posterizarr/Test", post(test_connection))
        .route("/Linlang/Posterizarr/Logs", get(logs))
}

async fn ensure_loaded(state: &PosterizarrState) -> ApiResult<()> {
    if state.service.load_failure() {
        state.service.load(&state.pool, &state.settings).await?;
    }
    Ok(())
}

async fn get_config(
    State(state): State<PosterizarrState>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<Json<PosterizarrConfigView>> {
    require_admin(&auth)?;
    let _lock = state.update_lock.lock().await;
    ensure_loaded(&state).await?;
    Ok(Json(state.service.config_view()))
}

async fn update_config(
    State(state): State<PosterizarrState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Json(patch): Json<UpdatePosterizarrConfigPayload>,
) -> ApiResult<Json<PosterizarrConfigView>> {
    require_admin(&auth)?;
    let _lock = state.update_lock.lock().await;
    ensure_loaded(&state).await?;
    state
        .service
        .save(&state.pool, &state.settings, patch)
        .await?;
    Ok(Json(state.service.config_view()))
}

async fn test_connection(
    State(state): State<PosterizarrState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Json(request): Json<PosterizarrTestRequest>,
) -> ApiResult<Json<PosterizarrTestResult>> {
    require_admin(&auth)?;
    {
        let _lock = state.update_lock.lock().await;
        ensure_loaded(&state).await?;
    }
    Ok(Json(state.service.test_connection(&request).await?))
}

async fn logs(
    State(state): State<PosterizarrState>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<Json<Vec<PosterizarrLogEntry>>> {
    require_admin(&auth)?;
    let _lock = state.update_lock.lock().await;
    ensure_loaded(&state).await?;
    Ok(Json(state.service.logs()))
}
