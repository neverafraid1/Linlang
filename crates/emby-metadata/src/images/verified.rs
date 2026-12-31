//! Common blocking reader for library sidecars and managed artwork.
use std::fs::Metadata;
use std::io::{self, Read, Seek};
use std::path::{Path, PathBuf};

fn rejected() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "Artwork is outside authorized storage or changed during open",
    )
}

#[cfg(unix)]
fn same_file_identity(a: &Metadata, b: &Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    a.dev() == b.dev() && a.ino() == b.ino()
}

#[cfg(not(unix))]
fn same_file_identity(a: &Metadata, b: &Metadata) -> bool {
    a.len() == b.len()
        && a.modified()
            .is_ok_and(|time| b.modified().ok() == Some(time))
}

/// Resolve directory mappings against configured roots only. A symlinked
/// directory inside a library may resolve into another root of that library.
// runtime-guard: allow-blocking(spawn_blocking-artwork-containment)
pub fn authorized_artwork_path(path: &Path, roots: &[PathBuf]) -> io::Result<PathBuf> {
    let canonical = std::fs::canonicalize(path)?;
    for root in roots {
        if root.as_os_str().is_empty() {
            continue;
        }
        match std::fs::canonicalize(root) {
            Ok(root) if canonical.starts_with(&root) => return Ok(canonical),
            Ok(_) => (),
            Err(error) if error.kind() == io::ErrorKind::NotFound => (),
            Err(error) => return Err(error),
        }
    }
    Err(rejected())
}

// runtime-guard: allow-blocking(spawn_blocking-artwork-descriptor)
fn verify_descriptor(
    file: &std::fs::File,
    canonical: &Path,
    before: &Metadata,
) -> io::Result<Metadata> {
    let opened = file.metadata()?;
    if !opened.is_file() || !same_file_identity(before, &opened) {
        return Err(rejected());
    }
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        let resolved = std::fs::read_link(format!("/proc/self/fd/{}", file.as_raw_fd()))?;
        if resolved != canonical {
            return Err(rejected());
        }
    }
    if std::fs::canonicalize(canonical)? != canonical
        || !same_file_identity(&opened, &std::fs::symlink_metadata(canonical)?)
    {
        return Err(rejected());
    }
    Ok(opened)
}

/// Call inside the owning blocking worker. The returned descriptor is
/// positioned at byte zero and is the only source for subsequent reads.
// runtime-guard: allow-blocking(spawn_blocking-artwork-open)
pub fn open_artwork(path: &Path, roots: &[PathBuf]) -> io::Result<(std::fs::File, u64)> {
    let before = std::fs::symlink_metadata(path)?;
    if before.is_symlink() {
        return Err(rejected());
    }
    if !before.is_file() {
        return Err(io::ErrorKind::NotFound.into());
    }
    let canonical = authorized_artwork_path(path, roots)?;
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    // Linux O_NOFOLLOW and O_NONBLOCK protect against a racing leaf
    // replacement (especially a FIFO) between lstat and open.
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "x86", target_arch = "riscv64")
    ))]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(0o400000 | 0o4000);
    }
    #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(0o100000 | 0o4000);
    }
    let mut file = options.open(&canonical)?;
    let opened = verify_descriptor(&file, &canonical, &before)?;
    let mut header = [0u8; 12];
    let count = opened.len().min(header.len() as u64) as usize;
    file.read_exact(&mut header[..count])?;
    if !matches!(
        image::guess_format(&header[..count]),
        Ok(image::ImageFormat::Jpeg
            | image::ImageFormat::Png
            | image::ImageFormat::WebP
            | image::ImageFormat::Gif
            | image::ImageFormat::Bmp)
    ) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Unsupported artwork signature",
        ));
    }
    file.rewind()?;
    Ok((file, opened.len()))
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn only_verified_regular_images_in_configured_roots_are_read() -> anyhow::Result<()> {
        tokio::task::spawn_blocking(check_open).await??;
        Ok(())
    }

    // runtime-guard: allow-blocking(spawn_blocking-artwork-open-test)
    fn check_open() -> io::Result<()> {
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir()?;
        let inside = dir.path().join("media");
        let outside = dir.path().join("other");
        std::fs::create_dir_all(inside.join("folder"))?;
        std::fs::create_dir(&outside)?;
        let roots = [inside.clone()];
        let good = inside.join("folder/poster.png");
        let secret = outside.join("poster.png");
        std::fs::write(&good, b"\x89PNG\r\n\x1a\none")?;
        std::fs::write(&secret, b"\x89PNG\r\n\x1a\ntwo")?;
        symlink(&good, inside.join("leaf.png"))?;
        symlink(&outside, inside.join("escape"))?;
        symlink(inside.join("folder"), inside.join("mapped"))?;
        assert!(open_artwork(&inside.join("leaf.png"), &roots).is_err());
        assert!(open_artwork(&inside.join("escape/poster.png"), &roots).is_err());
        assert!(open_artwork(&secret, &roots).is_err());
        std::fs::write(inside.join("fake.jpg"), b"private data")?;
        assert!(open_artwork(&inside.join("fake.jpg"), &roots).is_err());
        let (mut file, _) = open_artwork(&inside.join("mapped/poster.png"), &roots)?;
        std::fs::remove_file(&good)?;
        symlink(&secret, &good)?;
        assert!(open_artwork(&good, &roots).is_err());
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        assert!(bytes.ends_with(b"one"));
        Ok(())
    }
}
