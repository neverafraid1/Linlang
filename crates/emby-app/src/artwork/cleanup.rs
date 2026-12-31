use std::io;
use std::path::{Path, PathBuf};
use tracing::warn;

/// Only flat legacy originals are exclusively owned. Blobs, import files,
/// variants and chapter thumbnails have separate retention policies.
fn legacy_original(cache: &Path, path: &Path) -> bool {
    let Some(name) = path.file_name() else {
        return false;
    };
    cache.is_absolute()
        && cache.join("images").join(name).as_os_str() == path.as_os_str()
        && !name.as_encoded_bytes().starts_with(b".")
        && matches!(
            path.extension().and_then(|s| s.to_str()),
            Some("jpg" | "jpeg" | "png" | "webp" | "gif" | "bmp")
        )
}

pub async fn remove_unreferenced_image_paths(
    pool: &emby_db::PgPool,
    cache_dir: &Path,
    paths: &[String],
) -> emby_db::DbResult<u64> {
    let mut removed = 0;
    for path in paths {
        let candidate = Path::new(path);
        if !legacy_original(cache_dir, candidate) {
            continue;
        }
        let guard = emby_metadata::images::lock_image_path(candidate).await?;
        let cache = cache_dir.to_owned();
        let original = candidate.to_owned();
        let checked = tokio::task::spawn_blocking(move || checked_original(&cache, original))
            .await
            .map_err(io::Error::other)?;
        let Some(checked) = checked.inspect_err(|error| {
            warn!(%error, path, "Cannot inspect legacy artwork");
        })?
        else {
            continue;
        };
        // checked_original requires exact byte equality with the canonical
        // path. Never check one name and then unlink a resolved alias.
        if emby_db::repo::images::unreferenced_paths(pool, std::slice::from_ref(path))
            .await?
            .is_empty()
        {
            continue;
        }
        let result = tokio::task::spawn_blocking(move || {
            let _guard = guard;
            checked.remove()
        })
        .await
        .map_err(io::Error::other)?;
        match result {
            Ok(true) => removed += 1,
            Ok(false) => (),
            Err(error) if error.kind() == io::ErrorKind::NotFound => (),
            Err(error) => warn!(path, %error, "Failed to delete unreferenced artwork"),
        }
    }
    Ok(removed)
}

struct CheckedOriginal {
    path: PathBuf,
    #[cfg(target_os = "linux")]
    parent: std::os::fd::OwnedFd,
}

// runtime-guard: allow-blocking(spawn_blocking-legacy-artwork-inspection)
fn checked_original(cache: &Path, path: PathBuf) -> io::Result<Option<CheckedOriginal>> {
    if !legacy_original(cache, &path) {
        return Ok(None);
    }
    let directory = cache.join("images");
    for (part, directory) in [
        (cache, true),
        (directory.as_path(), true),
        (path.as_path(), false),
    ] {
        let meta = match std::fs::symlink_metadata(part) {
            Ok(meta) => meta,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        if meta.is_symlink() || (directory && !meta.is_dir()) || (!directory && !meta.is_file()) {
            return Ok(None);
        }
    }
    if std::fs::canonicalize(&path)?.as_os_str() != path.as_os_str() {
        return Ok(None);
    }
    #[cfg(target_os = "linux")]
    let parent = {
        use std::os::unix::fs::OpenOptionsExt;
        std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(directory)?
    };
    Ok(Some(CheckedOriginal {
        path,
        #[cfg(target_os = "linux")]
        parent: parent.into(),
    }))
}

impl CheckedOriginal {
    // runtime-guard: allow-blocking(spawn_blocking-legacy-artwork-unlink)
    fn remove(self) -> io::Result<bool> {
        // Pin the directory across reference verification. A parent replaced
        // by a symlink cannot redirect the final unlink.
        #[cfg(target_os = "linux")]
        let target = {
            use std::os::fd::AsRawFd;
            let parent = PathBuf::from(format!("/proc/self/fd/{}", self.parent.as_raw_fd()));
            if Some(std::fs::read_link(&parent)?.as_path()) != self.path.parent() {
                return Ok(false);
            }
            parent.join(self.path.file_name().ok_or(io::ErrorKind::InvalidInput)?)
        };
        #[cfg(not(target_os = "linux"))]
        let target = self.path.clone();
        if !std::fs::symlink_metadata(&target)?.is_file()
            || std::fs::canonicalize(&target)? != self.path
        {
            return Ok(false);
        }
        std::fs::remove_file(target)?;
        Ok(true)
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_exclusive_legacy_original_can_be_unlinked_through_the_pinned_directory()
    -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let cache = tokio::fs::canonicalize(root.path()).await?;
        let original = cache.join("images/old.jpg");
        tokio::fs::create_dir(cache.join("images")).await?;
        tokio::fs::write(&original, b"old").await?;
        let path = original.clone();
        let removed = tokio::task::spawn_blocking(move || {
            checked_original(&cache, path)?
                .ok_or(io::ErrorKind::InvalidInput)?
                .remove()
        })
        .await
        .map_err(io::Error::other)??;
        assert!(removed);
        assert!(!tokio::fs::try_exists(original).await?);
        Ok(())
    }

    #[tokio::test]
    async fn rejects_live_aliases_shared_blobs_chapters_and_symlinked_parents() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let dir = root.path().join("images");
        let chapter = root.path().join("chapters/frame.jpg");
        let live = dir.join("live.jpg");
        tokio::fs::create_dir_all(&dir).await?;
        tokio::fs::create_dir_all(root.path().join("chapters")).await?;
        tokio::fs::write(&live, b"live").await?;
        tokio::fs::write(&chapter, b"frame").await?;
        assert!(!legacy_original(root.path(), &chapter));
        assert!(!legacy_original(root.path(), &dir.join("blobs/abc.jpg")));
        assert!(!legacy_original(
            root.path(),
            &dir.join("rendered/variant.jpg")
        ));
        for (name, target) in [("a.jpg", &live), ("b.jpg", &chapter)] {
            let alias = dir.join(name);
            tokio::fs::symlink(target, &alias).await?;
            let cache = root.path().to_owned();
            assert!(
                tokio::task::spawn_blocking(move || checked_original(&cache, alias))
                    .await
                    .map_err(io::Error::other)??
                    .is_none()
            );
        }
        tokio::fs::rename(&dir, root.path().join("old")).await?;
        tokio::fs::symlink(root.path().join("chapters"), &dir).await?;
        let cache = root.path().to_owned();
        assert!(
            tokio::task::spawn_blocking(move || checked_original(&cache, dir.join("frame.jpg")))
                .await
                .map_err(io::Error::other)??
                .is_none()
        );
        assert_eq!(tokio::fs::read(chapter).await?, b"frame");
        assert_eq!(
            tokio::fs::read(root.path().join("old/live.jpg")).await?,
            b"live"
        );
        Ok(())
    }
}
