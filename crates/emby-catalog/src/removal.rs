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
    pub async fn plan(db: &PgPool, item: MediaItemRow, delete_parent: bool) -> DbResult<Self> {
        use items::RemovalScope;
        let library_id = item.library_id;
        let entity_id = item.entity_id;
        let (scope, versions) = if item.is_folder {
            (
                RemovalScope::Tree {
                    root: item.id,
                    entity_id,
                },
                items::removal_candidates(db, library_id, item.id).await?,
            )
        } else if delete_parent && matches!(item.r#type.as_str(), "Movie" | "Episode") {
            (
                RemovalScope::Group(entity_id),
                items::version_paths_for_entity(db, library_id, entity_id).await?,
            )
        } else {
            (RemovalScope::Version(entity_id), vec![(item.id, item.path)])
        };
        if !versions.iter().any(|(id, _)| *id == item.id) {
            return Err(emby_db::DbError::Conflict(
                "Media version left the group".into(),
            ));
        }
        Ok(Self {
            scope,
            library_id,
            versions,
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
