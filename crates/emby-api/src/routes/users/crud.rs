use super::*;
use crate::access::require_admin;
use crate::access::require_server_feature;
use axum::extract::ConnectInfo;
use emby_app::user_helpers::{ConfigurationUpdate, update_configuration};
use std::net::{IpAddr, SocketAddr};
use users::{ChangePasswordBody, ForgotPasswordBody, ForgotPasswordPinBody};

pub(super) async fn get_public_users(
    State(state): State<Users>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> ApiResult<impl IntoResponse> {
    let peer_ip = connect_info.map(|Extension(ConnectInfo(addr))| addr.ip());
    let (_, is_lan) =
        crate::access::resolve_client_network_checked(&state.accounts, &headers, peer_ip).await?;
    if !is_lan && !state.accounts.remote_access_enabled().await? {
        return Err(ApiError::Forbidden("Remote access is disabled".into()));
    }
    Ok(Json(users::public_users(state, is_lan).await?))
}

pub(super) async fn get_users(
    State(state): State<Users>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<impl IntoResponse> {
    require_server_feature(&state.accounts, &auth, "ManageServer").await?;
    Ok(Json(users::all_users(state).await?))
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct UserQueryParams {
    pub(super) item_id: Option<String>,
    #[serde(deserialize_with = "crate::query::empty_i32_as_none")]
    pub(super) start_index: Option<i32>,
    #[serde(deserialize_with = "crate::query::empty_i32_as_none")]
    pub(super) limit: Option<i32>,
    pub(super) is_hidden: Option<bool>,
    pub(super) is_disabled: Option<bool>,
    pub(super) name_starts_with_or_greater: Option<String>,
    pub(super) sort_order: Option<String>,
}

impl From<UserQueryParams> for users::UserFilter {
    fn from(q: UserQueryParams) -> Self {
        Self {
            start_index: q.start_index,
            limit: q.limit,
            is_hidden: q.is_hidden,
            is_disabled: q.is_disabled,
            name_starts_with_or_greater: q.name_starts_with_or_greater,
            sort_order: q.sort_order,
        }
    }
}
pub(super) async fn query_users(
    State(state): State<Users>,
    Extension(user): Extension<AuthenticatedUser>,
    Query(params): Query<UserQueryParams>,
) -> ApiResult<impl IntoResponse> {
    require_server_feature(&state.accounts, &user, "ManageServer").await?;
    Ok(Json(users::query(state, params.into()).await?))
}

pub(super) async fn get_user_item_access(
    State(state): State<Users>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(params): Query<UserQueryParams>,
) -> ApiResult<axum::response::Response> {
    let item_id = params.item_id.ok_or_else(|| ApiError::PlainText {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        message: "Object reference not set to an instance of an object.".into(),
    })?;
    if !is_well_formed_media_id(&item_id) {
        return Err(ApiError::PlainText {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: "Unrecognized Guid format.".into(),
        });
    }
    let resolved_item_id = parse_media_id(&item_id).ok_or_else(|| ApiError::PlainText {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        message: "Object reference not set to an instance of an object.".into(),
    })?;
    if !users::item_exists(&state, resolved_item_id).await? {
        return Err(ApiError::PlainText {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: "Object reference not set to an instance of an object.".into(),
        });
    }
    if auth.user_id.is_nil() {
        return Err(ApiError::PlainText {
            status: StatusCode::BAD_REQUEST,
            message: "Value cannot be null. (Parameter 'user')".into(),
        });
    }

    // Plain video-library media cannot carry Emby's per-item share grants.
    // The reference server rejects the read even for an administrator session;
    // success requires a separately provisioned shared-media fixture.
    Err(ApiError::PlainText {
        status: StatusCode::FORBIDDEN,
        message: "您没有被授予管理此内容的访问权限。请要求您的服务器管理员授予您适当的访问权限。"
            .into(),
    })
}

pub(super) async fn get_user_prefixes(
    State(state): State<Users>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(params): Query<UserQueryParams>,
) -> ApiResult<impl IntoResponse> {
    require_server_feature(&state.accounts, &auth, "ManageServer").await?;
    Ok(Json(users::prefixes(state, params.into()).await?))
}

async fn resolve_password_reset_rate_limit_ip(
    state: &Users,
    headers: &HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> ApiResult<Option<IpAddr>> {
    let peer_ip = connect_info.map(|Extension(ConnectInfo(addr))| addr.ip());
    let (client_ip, is_lan) =
        crate::access::resolve_client_network_checked(&state.accounts, headers, peer_ip).await?;
    Ok(client_ip.filter(|_| !is_lan))
}

pub(super) async fn forgot_password(
    State(state): State<Users>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    Json(body): Json<ForgotPasswordBody>,
) -> ApiResult<impl IntoResponse> {
    let rate_limit_ip =
        resolve_password_reset_rate_limit_ip(&state, &headers, connect_info).await?;
    Ok(Json(
        users::forgot_password(state, rate_limit_ip, body).await?,
    ))
}

pub(super) async fn redeem_forgot_password_pin(
    State(state): State<Users>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    Json(body): Json<ForgotPasswordPinBody>,
) -> ApiResult<impl IntoResponse> {
    let rate_limit_ip =
        resolve_password_reset_rate_limit_ip(&state, &headers, connect_info).await?;
    Ok(Json(
        users::redeem_forgot_password_pin(state, rate_limit_ip, body).await?,
    ))
}

pub(super) async fn get_user(
    State(state): State<Users>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(user_id): Path<String>,
) -> ApiResult<impl IntoResponse> {
    let uid = parse_user_uuid(&user_id)?;
    require_user_scope(&auth, uid, "access")?;
    Ok(Json(users::get(state, uid, user_id).await?))
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct UpdateUserBody {
    pub(super) name: Option<String>,
    pub(super) configuration: Option<Value>,
}

pub(super) async fn update_user(
    State(state): State<Users>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(user_id): Path<String>,
    Json(body): Json<UpdateUserBody>,
) -> ApiResult<impl IntoResponse> {
    let uid = parse_user_uuid(&user_id)?;
    if !auth.is_admin && auth.user_id != uid {
        return Err(ApiError::Forbidden("Cannot update another user".into()));
    }
    let configuration = body.configuration.ok_or_else(|| ApiError::PlainText {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        message: "Object reference not set to an instance of an object.".into(),
    })?;
    users::update(state, uid, user_id, auth.is_admin, body.name, configuration).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn delete_user(
    State(state): State<Users>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(user_id): Path<String>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    let uid = parse_user_uuid(&user_id)?;
    if !auth.user_id.is_nil() && auth.user_id == uid {
        return Err(ApiError::ValidationError(
            "Cannot delete the current user".into(),
        ));
    }
    users::delete(state, uid, user_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn create_user(
    State(state): State<Users>,
    Extension(auth): Extension<AuthenticatedUser>,
    Json(body): Json<CreateUserBody>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    Ok(Json(users::create(state, body).await?))
}

/// POST /Linlang/Users — Admin-only atomic user creation with optional initial password.
/// Keeps `POST /Users/New` 100% Emby-contract-compliant while eliminating the
/// two-step empty-password creation window in the Linlang Admin UI.
pub(super) async fn create_linlang_user(
    State(state): State<Users>,
    Extension(auth): Extension<AuthenticatedUser>,
    Json(body): Json<CreateLinlangUserBody>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    Ok(Json(users::create_with_password(state, body).await?))
}

pub(super) async fn change_password(
    State(state): State<Users>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(user_id): Path<String>,
    Json(body): Json<ChangePasswordBody>,
) -> ApiResult<impl IntoResponse> {
    let uid = parse_user_uuid(&user_id)?;
    if !auth.is_admin && auth.user_id != uid {
        return Err(ApiError::Forbidden(
            "Cannot change another user's password".into(),
        ));
    }
    users::change_password(
        state,
        uid,
        user_id,
        auth.is_admin,
        auth.user_id,
        auth.session_id,
        body,
    )
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn get_user_policy_not_found(
    Path(user_id): Path<String>,
) -> axum::response::Response {
    ApiError::PlainText {
        status: StatusCode::NOT_FOUND,
        message: format!("找不到文件 “/Users/{user_id}/Policy” 。"),
    }
    .into_response()
}

pub(super) async fn get_user_configuration_not_found(
    Path(user_id): Path<String>,
) -> axum::response::Response {
    ApiError::PlainText {
        status: StatusCode::NOT_FOUND,
        message: format!("找不到文件 “/Users/{user_id}/Configuration” 。"),
    }
    .into_response()
}

pub(super) async fn update_user_policy(
    State(state): State<Users>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(user_id): Path<String>,
    Json(body): Json<Value>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    let uid = parse_user_uuid(&user_id)?;
    users::update_policy(state, uid, user_id, body).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn update_user_configuration(
    State(state): State<Users>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(user_id): Path<String>,
    Json(body): Json<Value>,
) -> ApiResult<impl IntoResponse> {
    save_configuration(&state, &auth, &user_id, ConfigurationUpdate::Replace(&body)).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn connect_link_user(
    State(state): State<Users>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(user_id): Path<String>,
    Json(body): Json<Value>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    let uid = parse_user_uuid(&user_id)?;
    users::link(state, uid, body).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn connect_unlink_user(
    State(state): State<Users>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(user_id): Path<String>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    let uid = parse_user_uuid(&user_id)?;
    users::unlink(state, uid).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn clear_track_selections(
    State(state): State<Users>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((user_id, track_type)): Path<(String, String)>,
) -> ApiResult<impl IntoResponse> {
    let uid = parse_user_uuid(&user_id)?;
    require_user_scope(&auth, uid, "clear")?;
    users::clear_tracks(state, uid, user_id, track_type).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn get_typed_setting(
    State(state): State<Users>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((user_id, key)): Path<(String, String)>,
) -> ApiResult<impl IntoResponse> {
    let uid = parse_user_uuid(&user_id)?;
    require_user_scope(&auth, uid, "read")?;
    Ok(Json(users::typed_setting(state, uid, key).await?))
}

pub(super) async fn update_typed_setting(
    State(state): State<Users>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((user_id, key)): Path<(String, String)>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> ApiResult<impl IntoResponse> {
    let uid = parse_user_uuid(&user_id)?;
    require_user_scope(&auth, uid, "update")?;
    let setting_value = if body.is_empty() {
        Value::Null
    } else {
        let text = std::str::from_utf8(&body)
            .map_err(|_| ApiError::ValidationError("Typed setting must be UTF-8".into()))?;
        let is_json = headers
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next())
            .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("application/json"));
        match serde_json::from_str(text) {
            Ok(value) => value,
            Err(_) if is_json => {
                return Err(ApiError::ValidationError("Invalid JSON setting".into()));
            }
            Err(_) => Value::String(text.to_owned()),
        }
    };
    users::set_typed_setting(state, uid, key, setting_value).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// POST /Users/{user_id}/Configuration/Partial — 部分更新用户配置
pub(super) async fn update_user_configuration_partial(
    State(state): State<Users>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(user_id): Path<String>,
    Json(body): Json<Value>,
) -> ApiResult<impl IntoResponse> {
    save_configuration(&state, &auth, &user_id, ConfigurationUpdate::Patch(&body)).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn save_configuration(
    state: &Users,
    auth: &AuthenticatedUser,
    user_id: &str,
    update: ConfigurationUpdate<'_>,
) -> ApiResult<()> {
    let uid = parse_user_uuid(user_id)?;
    if !auth.is_admin && auth.user_id != uid {
        return Err(ApiError::Forbidden(
            "Cannot update another user's configuration".into(),
        ));
    }
    if !update_configuration(&state.accounts, uid, None, update).await? {
        return Err(ApiError::NotFound(format!("User {user_id} not found")));
    }
    Ok(())
}
