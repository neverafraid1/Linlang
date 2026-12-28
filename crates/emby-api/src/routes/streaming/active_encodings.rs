use super::*;

pub(super) async fn list_active_encodings(
    method: Method,
    Extension(_auth): Extension<AuthenticatedUser>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    if method == Method::HEAD {
        crate::router::emby_file_not_found_head_response(uri.path())
    } else {
        crate::router::emby_file_not_found_response(uri.path())
    }
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(crate) struct CancelEncodingsQuery {
    pub(crate) device_id: Option<String>,
    pub(crate) play_session_id: Option<String>,
}

pub(crate) async fn cancel_active_encodings_handler(
    State(state): State<emby_media::transcode::TranscodeControl>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<CancelEncodingsQuery>,
) -> ApiResult<StatusCode> {
    state
        .cancel(
            auth.user_id,
            &auth.device_id,
            auth.is_admin,
            q.play_session_id.as_deref(),
            q.device_id.as_deref(),
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}
impl axum::extract::FromRef<ApiState> for emby_media::transcode::TranscodeControl {
    fn from_ref(state: &ApiState) -> Self {
        Self::new(state.transcode_manager.clone())
    }
}
