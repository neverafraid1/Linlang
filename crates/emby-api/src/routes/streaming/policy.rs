use super::*;

use crate::access::feature_policy_denial;

pub(super) async fn transcode_plan_policy_denial(
    permissions: &MediaPermissions,
    access: emby_catalog::access::AccessService<'_>,
    auth: &AuthenticatedUser,
    plan: &PlaybackPlan,
) -> Option<Response> {
    let (flag, feature) = emby_app::streaming::denied_plan_feature(permissions, plan)?;
    feature_policy_denial(access, auth, permissions, flag, feature).await
}
