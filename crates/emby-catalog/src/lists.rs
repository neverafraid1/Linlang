//! Batched user-state and visibility-aware TV counts for an item page.
use crate::{resource_ids::parse_media_id, user_data::ListUserData};
use emby_db::{DbResult, PgPool, repo::VisibilityPolicy};
use emby_dto::base_item::BaseItemDto;
use std::collections::HashMap;
use uuid::Uuid;

/// Identity of the caller, independent of any requested data owner.
#[derive(Clone, Copy)]
pub struct ListActor<'a> {
    pub service: crate::access::AccessService<'a>,
    pub media_cache: &'a crate::MediaReadCache,
    pub user_id: Uuid,
    pub is_admin: bool,
}

#[derive(Debug, thiserror::Error)]
pub enum ListAccessError {
    #[error("Playlist not found")]
    MissingPlaylist,
    #[error("{0}")]
    Forbidden(&'static str),
    #[error(transparent)]
    Database(#[from] emby_db::DbError),
}

pub struct ListEnrichmentTargets {
    media_ids: Vec<i64>,
    series_ids: Vec<i64>,
    season_ids: Vec<i64>,
    include_tv_counts: bool,
}

impl ListEnrichmentTargets {
    pub fn from_items(items: &[BaseItemDto], include_tv_counts: bool) -> Self {
        let mut media_ids = Vec::with_capacity(items.len());
        let mut series_ids = Vec::new();
        let mut season_ids = Vec::new();
        for item in items {
            let Some(id) = item.id.as_deref().and_then(parse_media_id) else {
                continue;
            };
            media_ids.push(id);
            if include_tv_counts {
                match item.item_type.as_deref() {
                    Some("Series") => series_ids.push(id),
                    Some("Season") => season_ids.push(id),
                    _ => {}
                }
            }
        }
        media_ids.sort_unstable();
        media_ids.dedup();
        series_ids.sort_unstable();
        series_ids.dedup();
        season_ids.sort_unstable();
        season_ids.dedup();
        Self {
            media_ids,
            series_ids,
            season_ids,
            include_tv_counts,
        }
    }

    pub fn needs_counts(&self) -> bool {
        self.include_tv_counts && (!self.series_ids.is_empty() || !self.season_ids.is_empty())
    }

    pub async fn preload(
        self,
        pool: &PgPool,
        user_id: Uuid,
        policy: Option<VisibilityPolicy<'_>>,
    ) -> DbResult<ListUserData> {
        let counts_policy = if self.needs_counts() {
            Some(policy.ok_or_else(|| {
                emby_db::DbError::InternalError(
                    "Missing visibility policy for TV folder counts".into(),
                )
            })?)
        } else {
            None
        };
        let (user_data, tv_counts) = tokio::try_join!(
            async {
                if self.media_ids.is_empty() {
                    Ok(HashMap::new())
                } else {
                    emby_db::repo::playstate::get_for_user_and_ids(pool, user_id, &self.media_ids)
                        .await
                }
            },
            async {
                if let Some(policy) = counts_policy {
                    emby_db::repo::items::get_tv_folder_counts(
                        pool,
                        &self.series_ids,
                        &self.season_ids,
                        user_id,
                        policy,
                    )
                    .await
                } else {
                    Ok(HashMap::new())
                }
            },
        )?;
        Ok(ListUserData {
            user_data,
            tv_counts,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn list_targets_skip_system_roots_and_deduplicate_versions_and_folders() {
        let items = [
            ("1", "Series"),
            ("13", "Season"),
            ("10", "Series"),
            ("13", "Season"),
            ("bad", "Movie"),
            ("11", "Episode"),
        ]
        .map(|(id, kind)| BaseItemDto {
            id: Some(id.into()),
            item_type: Some(kind.into()),
            ..Default::default()
        });
        let targets = ListEnrichmentTargets::from_items(&items, true);
        assert_eq!(targets.media_ids, [10, 11, 13]);
        assert_eq!(targets.series_ids, [10]);
        assert_eq!(targets.season_ids, [13]);
        assert!(targets.needs_counts());
        let lightweight = ListEnrichmentTargets::from_items(&items, false);
        assert_eq!(lightweight.media_ids, targets.media_ids);
        assert!(!lightweight.needs_counts());
    }
}
