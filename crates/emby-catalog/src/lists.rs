//! Batched user-state and visibility-aware TV counts for an item page.
use crate::user_data::ListUserData;
use emby_db::{DbResult, PgPool, repo::VisibilityPolicy};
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
    versions: Vec<(i64, i64)>,
    series_ids: Vec<i64>,
    season_ids: Vec<i64>,
}

impl ListEnrichmentTargets {
    pub fn from_rows(rows: &[emby_db::models::MediaItemRow], include_tv_counts: bool) -> Self {
        Self::collect(
            rows.iter().map(|r| (r.id, r.content_id, r.r#type.as_str())),
            include_tv_counts,
        )
    }

    pub(crate) fn collect<'a>(
        rows: impl Iterator<Item = (i64, i64, &'a str)>,
        include_tv_counts: bool,
    ) -> Self {
        let mut versions = Vec::with_capacity(rows.size_hint().0);
        let mut series_ids = Vec::new();
        let mut season_ids = Vec::new();
        for (id, content, kind) in rows {
            versions.push((id, content));
            if include_tv_counts {
                match kind {
                    "Series" => series_ids.push(id),
                    "Season" => season_ids.push(id),
                    _ => {}
                }
            }
        }
        versions.sort_unstable();
        versions.dedup();
        series_ids.sort_unstable();
        series_ids.dedup();
        season_ids.sort_unstable();
        season_ids.dedup();
        Self {
            versions,
            series_ids,
            season_ids,
        }
    }

    pub async fn preload(
        self,
        pool: &PgPool,
        user_id: Uuid,
        policy: VisibilityPolicy<'_>,
    ) -> DbResult<ListUserData> {
        let mut ids: Vec<_> = self.versions.iter().map(|&(_, content)| content).collect();
        ids.sort_unstable();
        ids.dedup();
        let (by_content, tv_counts) = tokio::try_join!(
            emby_db::repo::playstate::get_by_content_ids(pool, user_id, ids),
            emby_db::repo::items::get_tv_folder_counts(
                pool,
                &self.series_ids,
                &self.season_ids,
                user_id,
                policy,
            ),
        )?;
        let user_data = self
            .versions
            .into_iter()
            .filter_map(|(id, content)| by_content.get(&content).map(|data| (id, data.clone())))
            .collect();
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
    fn list_targets_preserve_copies_and_deduplicate_versions_and_folders() {
        let rows = [
            (13, 3, "Season"),
            (10, 2, "Series"),
            (13, 3, "Season"),
            (11, 4, "Episode"),
            (14, 4, "Episode"),
        ];
        let targets = ListEnrichmentTargets::collect(rows.into_iter(), true);
        assert_eq!(targets.versions, [(10, 2), (11, 4), (13, 3), (14, 4)]);
        assert_eq!(targets.series_ids, [10]);
        assert_eq!(targets.season_ids, [13]);
        let lightweight = ListEnrichmentTargets::collect(rows.into_iter(), false);
        assert_eq!(lightweight.versions, targets.versions);
        assert!(lightweight.series_ids.is_empty() && lightweight.season_ids.is_empty());
    }
}
