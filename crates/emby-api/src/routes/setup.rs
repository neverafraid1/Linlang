//! First-run administrator setup for Linlang's bundled Web UI.
//!
//! This is intentionally a Linlang-specific surface. It is public only while
//! the database has no users, then becomes permanently unavailable.

use crate::error::{ApiError, ApiResult};
use axum::{
    Json, Router,
    extract::State,
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
};
use emby_app::authentication::Accounts;
use serde::{Deserialize, Serialize};
pub fn router() -> Router<Accounts> {
    Router::new()
        .route("/Setup/Status", get(get_setup_status))
        .route("/Setup/InitialAdmin", post(create_initial_administrator))
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct SetupStatus {
    needs_initial_admin: bool,
}

#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
struct InitialAdminBody {
    username: Option<String>,
    password: Option<String>,
}

async fn get_setup_status(State(state): State<Accounts>) -> ApiResult<impl IntoResponse> {
    Ok(Json(SetupStatus {
        needs_initial_admin: state.needs_initial_admin().await?,
    }))
}

async fn create_initial_administrator(
    State(state): State<Accounts>,
    Json(body): Json<InitialAdminBody>,
) -> ApiResult<impl IntoResponse> {
    let username = body
        .username
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| ApiError::ValidationError("Username is required".into()))?;
    let password = body
        .password
        .as_deref()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| ApiError::ValidationError("Password is required".into()))?;
    if password.chars().count() < 8 {
        return Err(ApiError::ValidationError(
            "Password must contain at least 8 characters".into(),
        ));
    }

    if !state.create_initial_admin(username, password).await? {
        return Err(ApiError::PlainText {
            status: StatusCode::CONFLICT,
            message: "Initial setup has already been completed.".into(),
        });
    }
    Ok(StatusCode::NO_CONTENT)
}
