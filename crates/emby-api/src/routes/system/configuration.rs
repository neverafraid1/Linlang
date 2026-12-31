use super::*;

pub(super) async fn get_system_health(
    State(state): State<SystemRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<impl IntoResponse> {
    require_server_feature(&state.accounts, &auth, "ManageServer").await?;
    let report = state.configuration.system_health().await;
    Ok(([(header::CACHE_CONTROL, "no-store")], Json(report)))
}

pub(super) async fn get_configuration(
    State(state): State<SystemRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<impl IntoResponse> {
    if !auth.is_admin {
        return Ok(Json(json!({})));
    }
    Ok(Json(state.configuration.get_configuration().await?))
}
pub(super) async fn get_metadata_provider_settings(
    State(state): State<SystemRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<impl IntoResponse> {
    require_server_feature(&state.accounts, &auth, "ManageServer").await?;
    let settings = state.configuration.get_metadata_provider_settings().await?;
    let configured = !settings.http_proxy.is_empty();
    let mut response = json!(settings);
    response["HttpProxyConfigured"] = json!(configured);
    Ok(([(header::CACHE_CONTROL, "no-store")], Json(response)))
}
pub(super) async fn update_configuration(
    State(state): State<SystemRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Json(body): Json<Value>,
) -> ApiResult<impl IntoResponse> {
    require_server_feature(&state.accounts, &auth, "ManageServer").await?;
    state.configuration.update_configuration(body).await?;
    Ok(StatusCode::NO_CONTENT)
}
pub(super) async fn get_config_section(
    State(state): State<SystemRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(key): Path<String>,
) -> ApiResult<impl IntoResponse> {
    require_server_feature(&state.accounts, &auth, "ReadServerConfiguration").await?;
    Ok(Json(state.configuration.get_config_section(key).await?))
}
pub(super) async fn update_config_section(
    State(state): State<SystemRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(key): Path<String>,
    Json(body): Json<Value>,
) -> ApiResult<impl IntoResponse> {
    require_server_feature(&state.accounts, &auth, "ManageServer").await?;
    state.configuration.update_config_section(key, body).await?;
    Ok(StatusCode::NO_CONTENT)
}
