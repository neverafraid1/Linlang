use super::*;

pub(super) async fn get_video_codec_info(
    State(state): State<CodecState>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    let codecs = state.video_codec_info().await?;
    Ok(Json(Value::Array(codecs.to_vec())))
}

pub(super) async fn get_default_codec_config(
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    // Linlang currently has no independently configured hardware codec defaults.
    // Returning an empty configuration is more accurate than claiming a generic
    // H.264 default that the transcoder does not actually apply.
    Ok(Json(json!([])))
}
