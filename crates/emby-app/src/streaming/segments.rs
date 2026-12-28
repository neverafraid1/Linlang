//! Authorize HLS output against the current catalog epoch before publishing a path.
use crate::{AppError, AppResult};
use emby_catalog::{access::CatalogAccess, resource_ids::parse_media_id};
use emby_media::transcode::{HlsSegmentOwnerMeta, TranscodeManager};
use std::{path::PathBuf, sync::Arc};
use uuid::Uuid;

pub struct HlsSegments {
    access: CatalogAccess,
    manager: Arc<TranscodeManager>,
}
pub enum SegmentLookup {
    Untracked,
    Mismatched,
    Tracked(Option<PathBuf>),
}
impl HlsSegments {
    pub fn new(access: CatalogAccess, manager: Arc<TranscodeManager>) -> Self {
        Self { access, manager }
    }
    pub fn catalog_access(&self) -> emby_catalog::access::AccessService<'_> {
        self.access.service()
    }
    pub async fn resolve(
        &self,
        user_id: Uuid,
        id: &str,
        source: Option<&str>,
        name: &str,
    ) -> AppResult<SegmentLookup> {
        let user = user_id.to_string();
        // Verify opaque storage ID, user, source and epoch without a database read.
        if let Some(parsed) = parse_media_id(id)
            && let Some(path) = self
                .manager
                .resolve_hls_segment_for_request(
                    &parsed.to_string(),
                    source,
                    &user,
                    self.access
                        .service()
                        .authorization
                        .visible_library_ids_epoch(),
                    name,
                )
                .await?
        {
            return Ok(SegmentLookup::Tracked(Some(path)));
        }
        let Some(meta) = self.manager.hls_segment_owner_meta(&user, name) else {
            return Ok(SegmentLookup::Untracked);
        };
        let Some(owner) = self.revalidate(user_id, id, source, &meta).await? else {
            return Ok(SegmentLookup::Mismatched);
        };
        Ok(SegmentLookup::Tracked(
            self.manager
                .resolve_hls_segment(&owner.to_string(), &user, name)
                .await?,
        ))
    }

    async fn revalidate(
        &self,
        user_id: Uuid,
        id: &str,
        explicit_source: Option<&str>,
        meta: &HlsSegmentOwnerMeta,
    ) -> AppResult<Option<i64>> {
        // Numeric IDs must be valid media IDs (`> 3`) matching the output binding;
        // non-numeric aliases are only valid when an explicit `MediaSourceId` is supplied
        // and matches the output's bound `media_source_id`.
        let requested_id = match parse_media_id(id) {
            Some(parsed_id) => Some(parsed_id.to_string()),
            None if id
                .trim()
                .parse::<i64>()
                .is_err_and(|e| matches!(e.kind(), std::num::IntErrorKind::InvalidDigit))
                && explicit_source.is_some() =>
            {
                None
            }
            None => return Ok(None),
        };
        if !meta.matches_request(requested_id.as_deref(), explicit_source) {
            return Ok(None);
        }
        let Some(owner_id) = parse_media_id(&meta.item_id) else {
            return Ok(None);
        };

        // Only an authorization failure on this output warrants retiring it.
        // A transient database error must not destroy a live session.
        let epoch_before = self
            .access
            .service()
            .authorization
            .visible_library_ids_epoch();
        let authorized: emby_db::DbResult<bool> = async {
            if !emby_catalog::access::policy_allows(
                self.access.service(),
                user_id,
                "EnableMediaPlayback",
            )
            .await?
            {
                return Ok(false);
            }
            let owner =
                emby_catalog::access::require_item_access(self.access.service(), user_id, owner_id)
                    .await?;
            Ok(owner.is_playable())
        }
        .await;
        match authorized {
            Ok(true) => {}
            Ok(false) | Err(emby_db::DbError::NotFound(_)) => {
                self.manager.cleanup_hls(&meta.session_id).await;
                return Err(AppError::Forbidden(
                    "Access to this media item is denied".into(),
                ));
            }
            Err(error) => return Err(error.into()),
        }

        // Before caching the new epoch, verify that the original catalog entry
        // is still accessible and selects the same physical version.
        let original = &meta.request_meta.requested_item_id;
        if !original.is_empty() && original != &meta.item_id {
            let Some(original_id) = parse_media_id(original) else {
                return Ok(None);
            };
            let (version, _) = emby_catalog::access::require_media_source_with_permissions(
                self.access.service(),
                user_id,
                original_id,
                meta.request_meta.media_source_id.as_deref(),
            )
            .await?;
            if !version.is_playable() || version.id != owner_id {
                return Ok(None);
            }
        }

        if self
            .access
            .service()
            .authorization
            .visible_library_ids_epoch()
            == epoch_before
        {
            self.manager.refresh_hls_output_access_epoch(
                &meta.storage_id,
                &user_id.to_string(),
                epoch_before,
            );
        }
        Ok(Some(owner_id))
    }
}
