//! Server-owned artifacts keyed by physical version or media path.

use std::path::Path;

use crate::media_probe::delete_central_mediainfo_sidecar;

/// Roots owned by the server, distinct from the library containing the media.
pub struct ArtifactDirs<'a> {
    pub cache_dir: &'a Path,
    pub data_dir: &'a Path,
}

async fn remove_directory(path: &Path) {
    if let Err(error) = tokio::fs::remove_dir_all(path).await
        && error.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(path = %path.display(), %error, "Cannot remove media artifact directory");
    }
}

/// In-place media changes invalidate derived data but keep managed subtitles.
pub async fn remove_version_caches(cache_dir: &Path, version_id: i64) {
    let id = version_id.to_string();
    for subdir in ["bif", "chapters", "subtitles", "attachments"] {
        remove_directory(&cache_dir.join(subdir).join(&id)).await;
    }
}

/// Called only after the version deletion has committed.
pub async fn remove_deleted_media_artifacts(
    dirs: ArtifactDirs<'_>,
    version_ids: &[i64],
    media_paths: &[String],
) {
    for id in version_ids {
        remove_version_caches(dirs.cache_dir, *id).await;
        remove_directory(&dirs.data_dir.join("subtitles").join(id.to_string())).await;
    }
    for path in media_paths {
        delete_central_mediainfo_sidecar(dirs.data_dir, Path::new(path)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::media_probe::central_mediainfo_sidecar_path;
    use std::fs;

    #[tokio::test]
    async fn deleted_version_removes_artifacts_but_preserves_sibling_sidecar()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let cache = root.path().join("cache");
        let data = root.path().join("data");
        let media = root.path().join("movie.mkv");
        let sibling = root.path().join("movie-mediainfo.json");
        let central =
            central_mediainfo_sidecar_path(&data, &media).ok_or("missing sidecar path")?;
        fs::create_dir_all(central.parent().ok_or("missing sidecar directory")?)?;
        fs::write(&central, b"{}")?;
        fs::write(&sibling, b"{}")?;
        let roots = [
            cache.join("bif"),
            cache.join("chapters"),
            cache.join("subtitles"),
            cache.join("attachments"),
            data.join("subtitles"),
        ];
        for dir in &roots {
            fs::create_dir_all(dir.join("100"))?;
            fs::create_dir_all(dir.join("101"))?;
        }
        remove_deleted_media_artifacts(
            ArtifactDirs {
                cache_dir: &cache,
                data_dir: &data,
            },
            &[100],
            &[media.to_string_lossy().into_owned()],
        )
        .await;

        for dir in &roots {
            assert!(!dir.join("100").try_exists()?);
            assert!(dir.join("101").try_exists()?);
        }
        assert!(!central.try_exists()?);
        assert!(sibling.try_exists()?);
        Ok(())
    }
}
