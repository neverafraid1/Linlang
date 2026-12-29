use crate::{ApiError, ApiResult, middleware::auth::AuthenticatedUser};
use axum::{
    Json,
    extract::{Extension, Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use emby_app::browse::{
    Browse,
    items::user_data::{self, HideFromResumeQuery},
};
pub(super) async fn favorite_get_not_found(
    Path((user_id, item_id)): Path<(String, String)>,
) -> Response {
    ApiError::PlainText {
        status: StatusCode::NOT_FOUND,
        message: format!("找不到文件 “/Users/{user_id}/FavoriteItems/{item_id}” 。"),
    }
    .into_response()
}

pub(super) async fn mark_favorite(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((user_id_str, id_str)): Path<(String, String)>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(
        user_data::set_favorite(state, auth, (user_id_str, id_str), true).await?,
    ))
}

pub(super) async fn unmark_favorite(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((user_id_str, id_str)): Path<(String, String)>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(
        user_data::set_favorite(state, auth, (user_id_str, id_str), false).await?,
    ))
}

pub(super) async fn hide_from_resume(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((user_id_str, id_str)): Path<(String, String)>,
    Query(query): Query<HideFromResumeQuery>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(
        user_data::hide_from_resume(state, auth, (user_id_str, id_str), query).await?,
    ))
}

pub(super) async fn item_rating(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((user_id_str, id_str)): Path<(String, String)>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(
        user_data::item_rating(state, auth, (user_id_str, id_str)).await?,
    ))
}
