//! REST endpoints for Trakt & DuckLog personal OAuth binding, sync options,
//! manual Pull/Push sync, and operation logs (`/Linlang/Scrobble/{provider}/*`).
//!
//! Security & auth invariants:
//! - Always operates strictly on the currently logged-in user (`auth.user_id`).
//! - Rejects API-key auth and `Uuid::nil()` (requires an interactive user login).
//! - Never leaks upstream OAuth tokens, client_ids, or upstream HTTP 401 codes.

use crate::error::{ApiError, ApiResult};
use axum::{
    Json, Router,
    extract::{Extension, Path, Query, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
};
use emby_dto::admin::{
    ScrobbleDeviceCodeStart, ScrobbleDevicePollResult, ScrobbleDevicePollStatus,
    ScrobbleExportReport, ScrobbleImportQuery, ScrobbleImportReport, ScrobbleLogEntry,
    ScrobbleOptionsPayload, ScrobbleStatus,
};

use uuid::Uuid;

use crate::middleware::auth::AuthenticatedUser;

use emby_app::scrobble::ScrobbleAccounts;
use emby_app::scrobble::{ScrobbleProvider, export_user, import_user};

pub fn router() -> Router<ScrobbleAccounts> {
    Router::new()
        .route("/Linlang/Scrobble/{provider}/Status", get(get_status))
        .route(
            "/Linlang/Scrobble/{provider}/DeviceCode",
            post(start_device_code),
        )
        .route(
            "/Linlang/Scrobble/{provider}/DevicePoll",
            post(poll_device_code),
        )
        .route(
            "/Linlang/Scrobble/{provider}/Disconnect",
            post(disconnect_account),
        )
        .route("/Linlang/Scrobble/{provider}/Options", post(update_options))
        .route(
            "/Linlang/Scrobble/{provider}/Sync/Import",
            post(trigger_import),
        )
        .route(
            "/Linlang/Scrobble/{provider}/Sync/Export",
            post(trigger_export),
        )
        .route(
            "/Linlang/Scrobble/{provider}/Logs",
            get(get_logs).delete(clear_logs),
        )
}

fn scrobble_context(raw: &str, auth: &AuthenticatedUser) -> ApiResult<(ScrobbleProvider, Uuid)> {
    let provider = ScrobbleProvider::parse(raw)
        .ok_or_else(|| ApiError::NotFound(format!("Unknown scrobble provider '{raw}'")))?;
    if auth.is_api_key || auth.user_id.is_nil() {
        return Err(ApiError::Forbidden(
            "Scrobble integration requires an interactive user login".into(),
        ));
    }
    Ok((provider, auth.user_id))
}

async fn get_status(
    State(state): State<ScrobbleAccounts>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(provider_raw): Path<String>,
) -> ApiResult<Json<ScrobbleStatus>> {
    let (provider, user_id) = scrobble_context(&provider_raw, &auth)?;

    Ok(Json(state.status(user_id, provider).await?))
}

async fn start_device_code(
    State(state): State<ScrobbleAccounts>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(provider_raw): Path<String>,
) -> ApiResult<Json<ScrobbleDeviceCodeStart>> {
    let (provider, user_id) = scrobble_context(&provider_raw, &auth)?;

    let dto = state
        .scrobble
        .client
        .start_device_flow(&state.context, user_id, provider)
        .await?;
    Ok(Json(dto))
}

async fn poll_device_code(
    State(state): State<ScrobbleAccounts>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(provider_raw): Path<String>,
) -> ApiResult<Json<ScrobbleDevicePollResult>> {
    let (provider, user_id) = scrobble_context(&provider_raw, &auth)?;

    let result = state
        .scrobble
        .client
        .poll_device_flow(&state.context, user_id, provider)
        .await?;
    if result.status == ScrobbleDevicePollStatus::Authorized {
        if let Err(err) = state.scrobble.reload(&state.context).await {
            tracing::warn!(%err, "Failed to reload scrobble cache after authorization");
        }
        let detail = match result.remote_username.as_deref() {
            Some(name) => format!("已连接账号 {name}"),
            None => "账号授权成功".into(),
        };
        state
            .scrobble
            .push_log(user_id, provider, "oauth.connect", true, detail);
    }
    Ok(Json(result))
}

async fn disconnect_account(
    State(state): State<ScrobbleAccounts>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(provider_raw): Path<String>,
) -> ApiResult<impl IntoResponse> {
    let (provider, user_id) = scrobble_context(&provider_raw, &auth)?;

    state.disconnect(user_id, provider).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn update_options(
    State(state): State<ScrobbleAccounts>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(provider_raw): Path<String>,
    Json(body): Json<ScrobbleOptionsPayload>,
) -> ApiResult<StatusCode> {
    let (provider, user_id) = scrobble_context(&provider_raw, &auth)?;

    state.update_options(user_id, provider, body).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn trigger_import(
    State(state): State<ScrobbleAccounts>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(provider_raw): Path<String>,
    Query(query): Query<ScrobbleImportQuery>,
) -> ApiResult<Json<ScrobbleImportReport>> {
    let (provider, user_id) = scrobble_context(&provider_raw, &auth)?;
    let force_full = query.force_full.unwrap_or(false);

    let report = import_user(
        &state.context,
        &state.scrobble,
        user_id,
        provider,
        force_full,
        None,
    )
    .await?;
    Ok(Json(report))
}

async fn trigger_export(
    State(state): State<ScrobbleAccounts>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(provider_raw): Path<String>,
) -> ApiResult<Json<ScrobbleExportReport>> {
    let (provider, user_id) = scrobble_context(&provider_raw, &auth)?;

    let report = export_user(&state.context, &state.scrobble, user_id, provider, None).await?;
    Ok(Json(report))
}

async fn get_logs(
    State(state): State<ScrobbleAccounts>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(provider_raw): Path<String>,
) -> ApiResult<Json<Vec<ScrobbleLogEntry>>> {
    let (provider, user_id) = scrobble_context(&provider_raw, &auth)?;
    Ok(Json(state.scrobble.get_logs(user_id, provider)))
}

async fn clear_logs(
    State(state): State<ScrobbleAccounts>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(provider_raw): Path<String>,
) -> ApiResult<impl IntoResponse> {
    let (provider, user_id) = scrobble_context(&provider_raw, &auth)?;
    state.scrobble.clear_logs(user_id, provider);
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_scrobble_provider_precedes_interactive_login_check() {
        let auth = AuthenticatedUser {
            user_id: Uuid::nil(),
            user_name: None,
            is_admin: true,
            is_api_key: true,
            device_id: String::new(),
            client_name: None,
            token: String::new(),
            session_id: String::new(),
        };
        assert!(matches!(
            scrobble_context("unknown", &auth),
            Err(ApiError::NotFound(message)) if message == "Unknown scrobble provider 'unknown'"
        ));
        assert!(matches!(
            scrobble_context("trakt", &auth),
            Err(ApiError::Forbidden(_))
        ));
    }
}
