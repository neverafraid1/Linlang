use super::*;

use crate::access::feature_policy_denial;

pub(super) async fn transcode_policy_denial(
    permissions: &MediaPermissions,
    access: emby_catalog::access::AccessService<'_>,
    auth: &AuthenticatedUser,
    video_codec: &str,
    audio_codec: &str,
) -> Option<Response> {
    let (flag, feature) = emby_app::streaming::denied_transcode_feature(
        permissions,
        !video_codec.eq_ignore_ascii_case("copy"),
        !audio_codec.eq_ignore_ascii_case("copy"),
    )?;
    feature_policy_denial(access, auth, permissions, flag, feature).await
}
