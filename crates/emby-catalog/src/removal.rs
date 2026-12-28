//! Keep the version and its observed path together until the database commit.
use emby_db::{DbResult, PgPool, models::MediaItemRow, repo::items};

pub struct MediaRemoval {
    pub scope: items::RemovalScope,
    pub library_id: i64,
    pub versions: Vec<(i64, Option<String>)>,
}
impl MediaRemoval {
    pub fn paths(&self) -> Vec<&str> {
        let mut paths: Vec<_> = self
            .versions
            .iter()
            .filter_map(|(_, p)| p.as_deref())
            .collect();
        paths.sort_unstable();
        paths.dedup();
        paths
    }
    pub async fn tree(db: &PgPool, item: &MediaItemRow) -> DbResult<Self> {
        let library_id = item.library_id;
        let versions = if item.is_folder {
            items::removal_candidates(db, library_id, item.id).await?
        } else {
            vec![(item.id, item.path.clone())]
        };
        Ok(Self {
            scope: if item.is_folder {
                items::RemovalScope::Tree {
                    root: item.id,
                    entity_id: item.entity_id,
                }
            } else {
                items::RemovalScope::Version(item.entity_id)
            },
            library_id,
            versions,
        })
    }
    pub async fn group(db: &PgPool, item: MediaItemRow) -> DbResult<Self> {
        let library_id = item.library_id;
        let anchor = item.id;
        let (scope, grouped) = match item.r#type.as_str() {
            "Movie" | "Episode" => (
                items::RemovalScope::Group(item.entity_id),
                items::get_by_entity_ids(db, &[item.entity_id]).await?,
            ),
            _ => (items::RemovalScope::Version(item.entity_id), vec![item]),
        };
        if !grouped.iter().any(|v| v.id == anchor) {
            return Err(emby_db::DbError::Conflict(
                "Media version left the group".into(),
            ));
        }
        if grouped.iter().any(|v| v.library_id != library_id) {
            return Err(emby_db::DbError::Conflict(
                "Media group spans multiple libraries".into(),
            ));
        }
        Ok(Self {
            scope,
            library_id,
            versions: grouped.into_iter().map(|v| (v.id, v.path)).collect(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn versions_sharing_a_path_only_remove_the_file_once() {
        let plan = MediaRemoval {
            scope: items::RemovalScope::Tree {
                root: 10,
                entity_id: 12,
            },
            library_id: 7,
            versions: vec![
                (8, Some("movie".into())),
                (9, Some("movie".into())),
                (10, None),
            ],
        };
        assert_eq!(plan.paths(), ["movie"]);
        assert_eq!(plan.versions.len(), 3);
    }
}
