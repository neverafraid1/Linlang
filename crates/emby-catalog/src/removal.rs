//! Resolve the complete removal set before handing any paths to the filesystem.
use emby_db::{DbResult, PgPool};
pub async fn item_tree_paths(
    db: &PgPool,
    item_id: i64,
    is_folder: bool,
    item_path: Option<&str>,
) -> DbResult<Vec<String>> {
    if !is_folder {
        return Ok(item_path.into_iter().map(str::to_string).collect());
    }
    emby_db::repo::items::get_item_tree_paths(db, item_id).await
}

async fn item_tree_ids(db: &PgPool, item_id: i64, is_folder: bool) -> DbResult<Vec<i64>> {
    if !is_folder {
        return Ok(vec![item_id]);
    }
    emby_db::repo::items::get_item_tree_ids(db, item_id).await
}

pub struct MediaRemoval {
    pub library_id: i64,
    pub item_ids: Vec<i64>,
    pub paths: Vec<String>,
}
impl MediaRemoval {
    fn new(library_id: i64, mut item_ids: Vec<i64>, mut paths: Vec<String>) -> Self {
        item_ids.sort_unstable();
        item_ids.dedup();
        paths.sort_unstable();
        paths.dedup();
        Self {
            library_id,
            item_ids,
            paths,
        }
    }
    pub async fn tree(db: &PgPool, item: &emby_db::models::MediaItemRow) -> DbResult<Self> {
        let item_ids = item_tree_ids(db, item.id, item.is_folder).await?;
        let paths = item_tree_paths(db, item.id, item.is_folder, item.path.as_deref()).await?;
        Ok(Self::new(item.library_id, item_ids, paths))
    }

    pub async fn group(db: &PgPool, item: emby_db::models::MediaItemRow) -> DbResult<Self> {
        let library_id = item.library_id;
        let grouped = match item.r#type.as_str() {
            "Movie" | "Episode" => {
                emby_db::repo::items::get_by_entity_ids(db, &[item.entity_id]).await?
            }
            _ => vec![item],
        };
        let item_ids = grouped.iter().map(|version| version.id).collect();
        let paths = grouped
            .iter()
            .filter_map(|version| version.path.clone())
            .collect();
        Ok(Self::new(library_id, item_ids, paths))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn versions_sharing_a_path_only_remove_the_file_once() {
        let plan = MediaRemoval::new(7, vec![9, 8, 9], vec!["movie".into(), "movie".into()]);
        assert_eq!(plan.item_ids, [8, 9]);
        assert_eq!(plan.paths, ["movie"]);
    }
}
