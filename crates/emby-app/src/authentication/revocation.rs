//! Shared local cleanup after revocation, including ambiguous commits.
use crate::{runtime::SessionRegistry, sessions::SessionUpdates};
use emby_media::transcode::TranscodeManager;
use std::collections::HashSet;

pub(super) async fn revoke_sessions(
    cache: &SessionRegistry,
    updates: &SessionUpdates,
    transcodes: &TranscodeManager,
    ids: impl IntoIterator<Item = String>,
    keep_session_id: Option<&str>,
) {
    let ids: HashSet<_> = ids
        .into_iter()
        .filter(|id| !id.is_empty() && Some(id.as_str()) != keep_session_id)
        .collect();
    let ids: Vec<_> = ids.into_iter().collect();
    cache.evict_cached_sessions_by_ids(&ids).await;
    for id in &ids {
        transcodes.cancel_by_auth_session(id);
    }
    updates.evict_sessions_capabilities(&ids);
    updates.invalidate();
}
