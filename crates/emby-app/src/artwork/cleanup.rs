use std::io;
use std::path::{Path, PathBuf};
use tracing::warn;

/// Remove managed cache files after all database owners release their paths.
/// Looking up live references at deletion time avoids a mutable refcount that
/// could drift after crashes, restores, or manual database maintenance.
pub async fn remove_unreferenced_image_paths(
    pool: &emby_db::PgPool,
    cache_dir: &Path,
    paths: &[String],
) -> emby_db::DbResult<u64> {
    if paths.is_empty() {
        return Ok(0);
    }
    let unreferenced = emby_db::repo::images::unreferenced_paths(pool, paths).await?;
    let cache_root = match tokio::fs::canonicalize(cache_dir).await {
        Ok(root) => root,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(error) => {
            warn!(
                cache_dir = %cache_dir.display(),
                %error,
                "Cannot resolve artwork cache directory for cleanup"
            );
            return Ok(0);
        }
    };
    let shared_blob_roots = [
        cache_root.join("images").join("blobs"),
        cache_root.join("emby-import-images"),
    ];
    let mut removed = 0;
    for path in unreferenced {
        let Some(path) = removable_image_path(&path, &cache_root, &shared_blob_roots).await else {
            continue;
        };
        match tokio::fs::remove_file(&path).await {
            Ok(()) => removed += 1,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                warn!(path = %path.display(), %error, "Failed to delete unreferenced artwork")
            }
        }
    }
    Ok(removed)
}

async fn removable_image_path(
    path: &str,
    cache_root: &Path,
    shared_blob_roots: &[PathBuf],
) -> Option<PathBuf> {
    let path = match tokio::fs::canonicalize(path).await {
        Ok(resolved) => resolved,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return None,
        Err(error) => {
            warn!(path, %error, "Cannot resolve unreferenced artwork path");
            return None;
        }
    };
    if !path.starts_with(cache_root) {
        warn!(path = %path.display(), "Refusing to delete artwork outside cache directory");
        return None;
    }
    // Shared content-addressed paths are reclaimed by the daily worker
    // after a grace period. Immediate unlinking could race a concurrent
    // owner that has observed the blob but has not committed its row yet.
    if shared_blob_roots.iter().any(|root| path.starts_with(root)) {
        return None;
    }
    Some(path)
}
