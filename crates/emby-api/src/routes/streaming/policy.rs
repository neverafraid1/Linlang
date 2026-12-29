use super::*;

use crate::access::feature_policy_denial;

pub(super) async fn transcode_policy_denial(
    permissions: &MediaPermissions,
    access: emby_catalog::access::AccessService<'_>,
    auth: &AuthenticatedUser,
    video_codec: &str,
    audio_codec: &str,
) -> Option<Response> {
    let needs_video_transcode = !video_codec.eq_ignore_ascii_case("copy");
    let needs_audio_transcode = !audio_codec.eq_ignore_ascii_case("copy");
    if needs_video_transcode
        && let Some(response) = feature_policy_denial(
            access,
            auth,
            permissions,
            "EnableVideoPlaybackTranscoding",
            "VideoPlaybackTranscoding",
        )
        .await
    {
        return Some(response);
    }
    if needs_audio_transcode
        && let Some(response) = feature_policy_denial(
            access,
            auth,
            permissions,
            "EnableAudioPlaybackTranscoding",
            "AudioPlaybackTranscoding",
        )
        .await
    {
        return Some(response);
    }
    if !needs_video_transcode
        && !needs_audio_transcode
        && let Some(response) = feature_policy_denial(
            access,
            auth,
            permissions,
            "EnablePlaybackRemuxing",
            "PlaybackRemuxing",
        )
        .await
    {
        return Some(response);
    }
    None
}
