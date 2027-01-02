use super::*;

pub(super) async fn get_video_codec_info(
    State(state): State<CodecState>,
) -> ApiResult<impl IntoResponse> {
    let codecs = state.video_codec_info().await?;
    Ok(Json(Value::Array(codecs.to_vec())))
}

pub(super) async fn get_default_codec_config() -> ApiResult<impl IntoResponse> {
    // Linlang currently has no independently configured hardware codec defaults.
    // Returning an empty configuration is more accurate than claiming a generic
    // H.264 default that the transcoder does not actually apply.
    Ok(Json(json!([])))
}
