use super::*;
use crate::access::require_admin;
use emby_app::authentication::keys;

pub(super) async fn list_api_keys(
    State(state): State<SessionRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(query): Query<ListApiKeysQuery>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    let start_index = parse_api_key_page_value(query.start_index.as_deref())?;
    let limit = parse_api_key_page_value(query.limit.as_deref())?;
    Ok(Json(
        keys::list(&state.accounts, admin_page_window(start_index, limit)).await?,
    ))
}

#[derive(Deserialize, Default)]
pub(super) struct ListApiKeysQuery {
    #[serde(rename = "StartIndex")]
    pub(super) start_index: Option<String>,
    #[serde(rename = "Limit")]
    pub(super) limit: Option<String>,
}

pub(super) fn parse_api_key_page_value(value: Option<&str>) -> ApiResult<Option<i32>> {
    value
        .map(|value| {
            value.parse::<i32>().map_err(|_| ApiError::PlainText {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                message: format!("The input string '{value}' was not in a correct format."),
            })
        })
        .transpose()
}

#[derive(Deserialize, Default)]
#[serde(default)]
pub(super) struct CreateApiKeyQuery {
    #[serde(rename = "app", alias = "App")]
    pub(super) app: Option<String>,
}

pub(super) async fn create_api_key(
    State(state): State<SessionRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<CreateApiKeyQuery>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    let name = q.app.unwrap_or_else(|| "API Key".into());
    let peer_ip = connect_info.map(|Extension(ConnectInfo(addr))| addr.ip());
    let ip_address = crate::access::resolve_request_ip_string(&state.accounts, &headers, peer_ip)
        .await
        .unwrap_or_default();
    keys::create(&state.accounts, name, ip_address).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn delete_api_key(
    State(state): State<SessionRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(key): Path<String>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    keys::delete(&state.auth_keys, &key).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn list_auth_providers(
    Extension(_auth): Extension<AuthenticatedUser>,
) -> impl IntoResponse {
    Json(json!([
        {
            "Name": "Default Authentication Provider",
            "Id": "Emby.Server.Implementations.Library.DefaultAuthenticationProvider"
        }
    ]))
}
