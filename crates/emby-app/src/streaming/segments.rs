//! Authorize HLS output against the current catalog epoch before publishing a path.
use crate::{AppError, AppResult};
use emby_catalog::{access::CatalogAccess, resource_ids::parse_media_id};
use emby_media::transcode::{HlsSegmentOwnerMeta, TranscodeManager};
use std::{path::PathBuf, sync::Arc};
use uuid::Uuid;

#[derive(Clone)]
pub struct HlsSegments {
    access: CatalogAccess,
    media_cache: emby_catalog::MediaReadCache,
    manager: Arc<TranscodeManager>,
}
pub enum SegmentLookup {
    Untracked,
    Mismatched,
    Tracked(Option<PathBuf>),
}
impl HlsSegments {
    pub fn new(
        access: CatalogAccess,
        media_cache: emby_catalog::MediaReadCache,
        manager: Arc<TranscodeManager>,
    ) -> Self {
        Self {
            access,
            media_cache,
            manager,
        }
    }
    fn epochs(&self) -> (u64, u64) {
        (
            self.catalog_access()
                .authorization
                .visible_library_ids_epoch(),
            self.media_cache.media_read_cache_epoch(),
        )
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
        let epochs = self.epochs();
        // Verify opaque storage ID, user, source and epoch without a database read.
        if let Some(parsed) = parse_media_id(id)
            && let Some(path) = self
                .manager
                .resolve_hls_segment_for_request(
                    &parsed.to_string(),
                    source,
                    &user,
                    epochs.0,
                    epochs.1,
                    name,
                )
                .await?
            && epochs == self.epochs()
        {
            return Ok(SegmentLookup::Tracked(Some(path)));
        }
        let Some(meta) = self.manager.hls_segment_owner_meta(&user, name) else {
            return Ok(SegmentLookup::Untracked);
        };
        let epochs = self.epochs();
        if !self.revalidate(user_id, id, source, &meta, epochs).await? {
            return Ok(SegmentLookup::Mismatched);
        }
        let path = self
            .manager
            .resolve_hls_segment(&meta.item_id, &user, name)
            .await?;
        self.require_current_epochs(epochs)?;
        Ok(SegmentLookup::Tracked(path))
    }

    fn require_current_epochs(&self, epochs: (u64, u64)) -> AppResult<()> {
        if self.epochs() != epochs {
            return Err(AppError::Conflict(
                "HLS access changed during validation".into(),
            ));
        }
        Ok(())
    }

    async fn revalidate(
        &self,
        user_id: Uuid,
        id: &str,
        explicit_source: Option<&str>,
        meta: &HlsSegmentOwnerMeta,
        epochs: (u64, u64),
    ) -> AppResult<bool> {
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
            None => return Ok(false),
        };
        if !meta.matches_request(requested_id.as_deref(), explicit_source) {
            return Ok(false);
        }
        let Some(owner_id) = parse_media_id(&meta.item_id) else {
            return Ok(false);
        };

        // A transient database error must not destroy a live session. A stale
        // result must neither publish a newer epoch nor revoke a replacement.
        let owner = self.authorized_owner(user_id, owner_id, meta).await;
        self.require_current_epochs(epochs)?;
        let owner = match owner {
            Ok(Some(owner)) => owner,
            Ok(None) | Err(emby_db::DbError::NotFound(_)) => {
                self.manager.retire_hls_output(meta).await;
                return Err(AppError::Forbidden(
                    "Access to this media item is denied".into(),
                ));
            }
            Err(error) => return Err(error.into()),
        };
        let Some(input) = owner.play_path() else {
            return Ok(false);
        };
        Ok(self.manager.refresh_hls_output_epochs(
            meta,
            &user_id.to_string(),
            input,
            epochs.0,
            epochs.1,
        ))
    }

    async fn authorized_owner(
        &self,
        user_id: Uuid,
        owner_id: i64,
        meta: &HlsSegmentOwnerMeta,
    ) -> emby_db::DbResult<Option<emby_db::models::MediaItemRow>> {
        let access = self.catalog_access();
        if !emby_catalog::access::policy_allows(access, user_id, "EnableMediaPlayback").await? {
            return Ok(None);
        }
        let owner = emby_catalog::access::require_item_access(access, user_id, owner_id).await?;
        if !owner.is_playable() {
            return Ok(None);
        }
        // Re-resolve the original catalog entry and its selected media source.
        let original = &meta.request_meta.requested_item_id;
        if !original.is_empty() && original != &meta.item_id {
            let Some(original_id) = parse_media_id(original) else {
                return Ok(None);
            };
            let (version, _) = emby_catalog::access::require_media_source_with_permissions(
                access,
                user_id,
                original_id,
                meta.request_meta.media_source_id.as_deref(),
            )
            .await?;
            if !version.is_playable() || version.id != owner_id {
                return Ok(None);
            }
        }
        Ok(Some(owner))
    }
}
