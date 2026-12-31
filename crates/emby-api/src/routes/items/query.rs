use std::net::SocketAddr;

use crate::{
    ApiResult,
    access::{browse_for_request, emby_guid_format_error, emby_object_ref_error},
    middleware::auth::AuthenticatedUser,
};
use emby_app::browse::{
    Browse,
    items::{
        self,
        query::{self, ItemCountsQuery, ItemsQuery, LatestQuery, UserItemDetailQuery},
    },
    params::empty_items_value,
};
use emby_app::resource_ids::is_well_formed_media_id;
use serde_json::Value;
use uuid::Uuid;
pub(super) async fn get_user_item(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((user_id_str, id_str)): Path<(String, String)>,
    Query(detail_query): Query<UserItemDetailQuery>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> ApiResult<impl IntoResponse> {
    let state = browse_for_request(state, &headers, connect_info).await?;
    Ok((
        [(header::CONTENT_TYPE, "application/json")],
        query::get_user_item(state, auth, (user_id_str, id_str), detail_query).await?,
    ))
}

pub(super) async fn get_latest_items(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(user_id_str): Path<String>,
    Query(q): Query<LatestQuery>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> ApiResult<impl IntoResponse> {
    let state = browse_for_request(state, &headers, connect_info).await?;
    Ok(Json(
        query::get_latest_items(state, auth, user_id_str, q).await?,
    ))
}

use axum::{
    Json,
    extract::{ConnectInfo, Extension, OriginalUri, Path, Query, State},
    http::{HeaderMap, Method, StatusCode, header},
    response::{IntoResponse, Response},
};
pub(super) async fn get_search_hints(
    method: Method,
    Extension(_auth): Extension<AuthenticatedUser>,
    uri: OriginalUri,
) -> Response {
    if method == Method::GET {
        return Json(Vec::<Value>::new()).into_response();
    }
    crate::router::fallback_handler(uri, method).await
}

pub(super) async fn update_items_access(
    Extension(auth): Extension<AuthenticatedUser>,
    Json(body): Json<Value>,
) -> ApiResult<impl IntoResponse> {
    if auth.user_id.is_nil() {
        return Err(emby_object_ref_error());
    }

    let user_id_values = body
        .get("UserIds")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str);
    for user_id in user_id_values {
        Uuid::parse_str(user_id).map_err(|_| emby_guid_format_error())?;
    }

    // Emby keeps item-level share grants separate from library policy. Plain
    // video-library items have no share state to update, so this route is a
    // successful compatibility operation rather than a library-wide policy
    // mutation. Library visibility remains exclusively controlled by the
    // user policy endpoints.
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn leave_shared_item(
    Extension(_auth): Extension<AuthenticatedUser>,
) -> impl IntoResponse {
    StatusCode::NO_CONTENT
}

pub(super) async fn get_critic_reviews(Path(_id): Path<String>) -> ApiResult<impl IntoResponse> {
    // The reference server currently treats critic reviews as an optional
    // provider result: even malformed or unknown item IDs yield this empty
    // envelope rather than an item-resolution error.
    Ok(Json(empty_items_value()))
}

pub(super) async fn get_intros(
    Extension(_auth): Extension<AuthenticatedUser>,
    Path((user_id_str, id_str)): Path<(String, String)>,
) -> ApiResult<impl IntoResponse> {
    if Uuid::parse_str(&user_id_str).is_err() || !is_well_formed_media_id(&id_str) {
        return Err(emby_guid_format_error());
    }
    Ok(Json(empty_items_value()))
}
pub(super) async fn query_items(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<ItemsQuery>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> ApiResult<impl IntoResponse> {
    let state = browse_for_request(state, &headers, connect_info).await?;
    Ok(Json(query::query_items(state, auth, q).await?))
}

pub(super) async fn get_item_counts(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<ItemCountsQuery>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(query::get_item_counts(state, auth, q).await?))
}

pub(super) async fn get_item_prefixes(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<ItemsQuery>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(query::get_item_prefixes(state, auth, q).await?))
}

pub(super) async fn get_items_intros(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(query::get_items_intros(state, auth).await?))
}

pub(super) async fn make_item_private(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
) -> ApiResult<impl IntoResponse> {
    query::set_item_public(state, auth, id, false).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn make_item_public(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
) -> ApiResult<impl IntoResponse> {
    query::set_item_public(state, auth, id, true).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn get_user_items(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(user_id_str): Path<String>,
    Query(q): Query<ItemsQuery>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> ApiResult<impl IntoResponse> {
    let state = browse_for_request(state, &headers, connect_info).await?;
    Ok(Json(
        query::get_user_items(state, auth, user_id_str, q).await?,
    ))
}

pub(super) async fn get_local_trailers(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((user_id_str, id_str)): Path<(String, String)>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> ApiResult<impl IntoResponse> {
    let state = browse_for_request(state, &headers, connect_info).await?;
    Ok(Json(
        query::get_local_trailers(state, auth, (user_id_str, id_str)).await?,
    ))
}

pub(super) async fn get_special_features(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((user_id_str, id_str)): Path<(String, String)>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> ApiResult<impl IntoResponse> {
    let state = browse_for_request(state, &headers, connect_info).await?;
    Ok(Json(
        query::get_special_features(state, auth, (user_id_str, id_str)).await?,
    ))
}

pub(super) async fn get_resume_items(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(user_id_str): Path<String>,
    Query(q): Query<ItemsQuery>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> ApiResult<impl IntoResponse> {
    let state = browse_for_request(state, &headers, connect_info).await?;
    Ok(Json(
        query::get_resume_items(state, auth, user_id_str, q).await?,
    ))
}

pub(super) async fn get_user_root(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(user_id_str): Path<String>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(items::get_user_root(state, auth, user_id_str).await?))
}
