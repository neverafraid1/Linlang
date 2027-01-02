//! Preserve original sidecars independently of the reduced discovery scope.
use crate::mount::*;
use emby_db::models::LibraryRow;
use emby_scanner::scanner::ScanTarget;
pub use emby_scanner::scanner::discovery_options;
use std::{
    collections::HashSet,
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::Arc,
};
use tracing::debug;
pub struct IncrementalRoot<'a> {
    path: &'a Path,
    canonical: Option<PathBuf>,
    exists: bool,
}

async fn incremental_root<'a>(
    root: &'a Path,
    protection: &SharedMountProtection,
) -> Option<IncrementalRoot<'a>> {
    let exists = match probe_with_backoff(protection, root, root, probe_metadata(root)).await {
        Ok(meta) => meta.is_dir(),
        Err(error) if error.kind() == ErrorKind::NotFound => false,
        Err(_) => return None,
    };
    let canonical = probe_with_backoff(protection, root, root, probe_canonical_path(root))
        .await
        .ok();
    (!path_backed_off(protection, root)).then_some(IncrementalRoot {
        path: root,
        canonical,
        exists,
    })
}

fn is_hidden_os_name(name: Option<&std::ffi::OsStr>) -> bool {
    name.is_some_and(|n| n.as_encoded_bytes().starts_with(b"."))
}

fn has_hidden_relative_component(library_root: &Path, target: &Path) -> bool {
    let Ok(relative) = target.strip_prefix(library_root) else {
        return false;
    };
    relative.components().any(|component| {
        matches!(
            component,
            std::path::Component::Normal(name) if name.as_encoded_bytes().starts_with(b".")
        )
    })
}

fn sidecar_is_hidden_under_roots(library_paths: &[PathBuf], sidecar: &Path) -> bool {
    let Some(root) = library_paths
        .iter()
        .filter(|root| sidecar.starts_with(root.as_path()))
        .max_by_key(|root| root.components().count())
    else {
        return false;
    };
    has_hidden_relative_component(root, sidecar)
}

async fn is_symlink_dir_cycle_or_root_escape(
    roots: &[IncrementalRoot<'_>],
    matched: &IncrementalRoot<'_>,
    logical_dir: &Path,
    target_meta: &std::fs::Metadata,
    protection: &SharedMountProtection,
) -> Option<bool> {
    let target_canonical = probe_with_backoff(
        protection,
        matched.path,
        logical_dir,
        probe_canonical_path(logical_dir),
    )
    .await
    .ok()?;
    // Reject symlinks targeting or enclosing any configured library root so
    // incremental discovery cannot bypass cycle guards or root boundaries.
    if roots.iter().any(|r| {
        r.canonical
            .as_ref()
            .is_some_and(|rc| rc.starts_with(&target_canonical))
            || r.path.starts_with(&target_canonical)
    }) {
        return Some(true);
    }

    #[cfg(unix)]
    let target_dev_ino = {
        use std::os::unix::fs::MetadataExt;
        (target_meta.ino() != 0).then_some((target_meta.dev(), target_meta.ino()))
    };
    #[cfg(not(unix))]
    let _ = target_meta;

    let mut cursor = logical_dir.parent();
    while let Some(ancestor) = cursor {
        if !ancestor.starts_with(matched.path) {
            break;
        }
        let ancestor_canonical = probe_with_backoff(
            protection,
            matched.path,
            ancestor,
            probe_canonical_path(ancestor),
        )
        .await
        .ok()?;
        if ancestor_canonical == target_canonical
            || ancestor_canonical.starts_with(&target_canonical)
        {
            return Some(true);
        }
        #[cfg(unix)]
        if let Some(target_id) = target_dev_ino {
            use std::os::unix::fs::MetadataExt;
            let ancestor_meta =
                probe_with_backoff(protection, matched.path, ancestor, probe_metadata(ancestor))
                    .await
                    .ok()?;
            if ancestor_meta.ino() != 0 && (ancestor_meta.dev(), ancestor_meta.ino()) == target_id {
                return Some(true);
            }
        }
        if ancestor == matched.path {
            break;
        }
        cursor = ancestor.parent();
    }
    Some(false)
}

async fn classify_incremental_path<'a>(
    path: &'a Path,
    parent: &'a Path,
    root: &Path,
    protection: &SharedMountProtection,
) -> Option<(&'a Path, bool, Option<std::fs::Metadata>)> {
    match probe_with_backoff(protection, root, path, probe_symlink_metadata(path)).await {
        Ok(meta) if meta.is_dir() => Some((path, false, None)),
        Ok(meta) if meta.is_symlink() => {
            match probe_with_backoff(protection, root, path, probe_metadata(path)).await {
                Ok(target_meta) if target_meta.is_dir() => Some((path, false, Some(target_meta))),
                Ok(_) => Some((parent, false, None)),
                Err(error) if error.kind() == ErrorKind::NotFound => Some((parent, false, None)),
                Err(_) => None,
            }
        }
        Ok(_) => Some((parent, false, None)),
        Err(error) if error.kind() == ErrorKind::NotFound => Some((parent, true, None)),
        Err(_) => None,
    }
}

async fn incremental_candidate(
    roots: &[IncrementalRoot<'_>],
    path: &Path,
    ignore_hidden: bool,
    protection: &SharedMountProtection,
) -> Option<ScanTarget> {
    // Watchers may deliver the canonical spelling of a configured symlink.
    let root = roots
        .iter()
        .filter(|r| {
            path.starts_with(r.path) || r.canonical.as_ref().is_some_and(|p| path.starts_with(p))
        })
        .max_by_key(|r| r.path.components().count())
        .map_or(path, |r| r.path);
    let parent = path.parent().unwrap_or(path);
    let (dir, vanished, symlink_dir_meta) =
        classify_incremental_path(path, parent, root, protection).await?;
    let canonical = if symlink_dir_meta.is_some() {
        // Keep the logical child name beneath its canonical parent so a
        // symlinked library root still rebases to its configured spelling.
        canonicalize_existing_ancestor(parent, root, protection)
            .await
            .ok()?
            .zip(path.file_name())
            .map(|(canon_parent, name)| canon_parent.join(name))
    } else {
        canonicalize_existing_ancestor(dir, root, protection)
            .await
            .ok()?
    };
    let (matched, candidate) = roots
        .iter()
        .filter_map(|r| {
            rebase_watcher_directory_with_canonical(
                r.path,
                r.canonical.as_deref(),
                dir,
                canonical.as_deref(),
            )
            .map(|candidate| (r, candidate))
        })
        .max_by_key(|(r, _)| r.path.components().count())?;

    if ignore_hidden
        && (has_hidden_relative_component(matched.path, &candidate)
            || (dir != path && is_hidden_os_name(path.file_name())))
    {
        return None;
    }

    // Never climb from a vanished subdirectory to a recursive root scan.
    if vanished && matched.exists {
        if !is_sidecar_file(path) {
            return None;
        }
        let exists = probe_with_backoff(
            protection,
            matched.path,
            &candidate,
            probe_path_exists(&candidate),
        )
        .await
        .ok()?;
        if !exists {
            return None;
        }
    }
    if candidate == matched.path {
        return Some(ScanTarget::ShallowDir(candidate));
    }
    if let Some(target_meta) = symlink_dir_meta
        && is_symlink_dir_cycle_or_root_escape(roots, matched, &candidate, &target_meta, protection)
            .await?
    {
        return None;
    }
    Some(ScanTarget::RecursiveDir(candidate))
}

/// Reduce filesystem changes to the smallest set of containing directories.
pub async fn incremental_scan_targets_async(
    library_paths: &[PathBuf],
    changed_paths: &HashSet<PathBuf>,
    protection: &SharedMountProtection,
) -> Vec<ScanTarget> {
    incremental_scan_targets_with_options_async(library_paths, changed_paths, false, protection)
        .await
}

pub async fn incremental_scan_targets_with_options_async(
    library_paths: &[PathBuf],
    changed_paths: &HashSet<PathBuf>,
    ignore_hidden: bool,
    protection: &SharedMountProtection,
) -> Vec<ScanTarget> {
    let roots = collect_incremental_roots(library_paths, protection).await;
    incremental_scan_targets_for_roots(&roots, changed_paths, ignore_hidden, protection).await
}

pub async fn collect_incremental_roots<'a>(
    library_paths: &'a [PathBuf],
    protection: &SharedMountProtection,
) -> Vec<IncrementalRoot<'a>> {
    let mut roots = Vec::with_capacity(library_paths.len());
    for root in library_paths {
        if let Some(root) = incremental_root(root, protection).await {
            roots.push(root);
        }
    }
    roots
}

async fn incremental_scan_targets_for_roots(
    roots: &[IncrementalRoot<'_>],
    changed_paths: &HashSet<PathBuf>,
    ignore_hidden: bool,
    protection: &SharedMountProtection,
) -> Vec<ScanTarget> {
    if roots.is_empty() {
        return Vec::new();
    }
    let mut recursive_candidates = std::collections::HashSet::new();
    let mut shallow_candidates = std::collections::HashSet::new();

    for path in changed_paths {
        match incremental_candidate(roots, path, ignore_hidden, protection).await {
            Some(ScanTarget::ShallowDir(dir)) => {
                shallow_candidates.insert(dir);
            }
            Some(ScanTarget::RecursiveDir(dir)) => {
                recursive_candidates.insert(dir);
            }
            None => {}
        }
    }

    let minimized_recursive = minimize_scan_candidates(recursive_candidates);
    let mut targets: Vec<ScanTarget> = minimized_recursive
        .iter()
        .cloned()
        .map(ScanTarget::RecursiveDir)
        .collect();

    let mut shallow_sorted: Vec<PathBuf> = shallow_candidates.into_iter().collect();
    shallow_sorted.sort();
    for dir in shallow_sorted {
        if minimized_recursive.iter().any(|rec| dir.starts_with(rec)) {
            continue;
        }
        targets.push(ScanTarget::ShallowDir(dir));
    }
    targets.retain(|target| !path_backed_off(protection, target.path()));
    targets.sort_by(|a, b| a.path().cmp(b.path()));
    targets
}

/// Rebase watcher-reported sidecar paths onto the configured library root spelling
/// so symlinked library roots match discovered local sidecar paths identically.
pub async fn rebase_changed_sidecars_for_roots(
    roots: &[IncrementalRoot<'_>],
    changed_sidecars: &HashSet<PathBuf>,
    protection: &SharedMountProtection,
) -> HashSet<PathBuf> {
    let mut rebased = HashSet::with_capacity(changed_sidecars.len());
    for path in changed_sidecars {
        if roots.iter().any(|r| path.starts_with(r.path)) {
            rebased.insert(path.clone());
            continue;
        }
        let Some(file_name) = path.file_name() else {
            rebased.insert(path.clone());
            continue;
        };
        let parent = path.parent().unwrap_or(path);
        let root = roots
            .iter()
            .filter(|r| {
                path.starts_with(r.path)
                    || r.canonical.as_ref().is_some_and(|p| path.starts_with(p))
            })
            .max_by_key(|r| r.path.components().count())
            .map_or(path.as_path(), |r| r.path);
        let canonical_parent = canonicalize_existing_ancestor(parent, root, protection)
            .await
            .ok()
            .flatten();
        if let Some(rebased_dir) = roots
            .iter()
            .filter_map(|r| {
                rebase_watcher_directory_with_canonical(
                    r.path,
                    r.canonical.as_deref(),
                    parent,
                    canonical_parent.as_deref(),
                )
                .map(|dir| (r, dir))
            })
            .max_by_key(|(r, _)| r.path.components().count())
            .map(|(_, dir)| dir)
        {
            rebased.insert(rebased_dir.join(file_name));
        } else {
            rebased.insert(path.clone());
        }
    }
    rebased
}

pub async fn incremental_scan_paths_async(
    library_paths: &[PathBuf],
    changed_paths: &std::collections::HashSet<PathBuf>,
) -> Vec<PathBuf> {
    let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
    incremental_scan_targets_async(library_paths, changed_paths, &protection)
        .await
        .into_iter()
        .map(|target| target.path().to_path_buf())
        .collect()
}

async fn probe_canonical_path(path: &Path) -> std::io::Result<PathBuf> {
    run_mount_probe_with_timeout(
        MOUNT_PROBE_TIMEOUT,
        "canonical path",
        tokio::fs::canonicalize(path),
    )
    .await
}

async fn canonicalize_existing_ancestor(
    path: &Path,
    root: &Path,
    protection: &SharedMountProtection,
) -> std::io::Result<Option<PathBuf>> {
    let mut tail = Vec::new();
    for ancestor in path.ancestors() {
        match probe_with_backoff(protection, root, ancestor, probe_canonical_path(ancestor)).await {
            Ok(mut canonical) => {
                for component in tail.into_iter().rev() {
                    canonical.push(component);
                }
                return Ok(Some(canonical));
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        if let Some(name) = ancestor.file_name() {
            tail.push(name.to_os_string());
        } else {
            break;
        }
    }
    Ok(None)
}

fn rebase_watcher_directory_with_canonical(
    root: &Path,
    canonical_root: Option<&Path>,
    changed_directory: &Path,
    canonical_changed: Option<&Path>,
) -> Option<PathBuf> {
    if changed_directory.starts_with(root) {
        return Some(changed_directory.into());
    }

    #[cfg(target_os = "macos")]
    {
        let var_root = Path::new("/var");
        let private_var_root = Path::new("/private/var");
        let alias_root = if let Ok(relative_root) = root.strip_prefix(var_root) {
            private_var_root.join(relative_root)
        } else if let Ok(relative_root) = root.strip_prefix(private_var_root) {
            var_root.join(relative_root)
        } else {
            root.into()
        };

        if alias_root != root {
            if let Ok(relative) = changed_directory.strip_prefix(&alias_root) {
                return Some(root.join(relative));
            }
        }
    }

    let normalized_root = canonical_root?;
    let normalized_changed = canonical_changed?;
    normalized_changed
        .strip_prefix(normalized_root)
        .ok()
        .map(|relative| root.join(relative))
}

fn minimize_scan_candidates(candidates: std::collections::HashSet<PathBuf>) -> Vec<PathBuf> {
    let mut candidates: Vec<_> = candidates.into_iter().collect();
    candidates.sort_by(|left, right| {
        left.components()
            .count()
            .cmp(&right.components().count())
            .then_with(|| left.cmp(right))
    });

    let mut minimized = Vec::with_capacity(candidates.len());
    for candidate in candidates {
        if minimized
            .iter()
            .any(|parent: &PathBuf| candidate.starts_with(parent))
        {
            continue;
        }
        minimized.push(candidate);
    }
    minimized
}

pub fn collapse_incremental_target_dir(path: &Path) -> PathBuf {
    let looks_like_media_or_sidecar =
        emby_scanner::formats::is_media_file(path) || is_sidecar_file(path);
    if looks_like_media_or_sidecar {
        path.parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .map(Path::to_path_buf)
            .unwrap_or_else(|| path.to_path_buf())
    } else {
        path.to_path_buf()
    }
}

pub async fn resolve_library_scan_targets_and_sidecars(
    lib: &LibraryRow,
    library_paths: &[PathBuf],
    incremental_paths: Option<&HashSet<PathBuf>>,
    changed_sidecars: &HashSet<PathBuf>,
    ignore_hidden: bool,
    protection: &SharedMountProtection,
) -> Option<(Vec<ScanTarget>, HashSet<PathBuf>)> {
    let (targets, mut sidecars) = match incremental_paths {
        Some(paths) => {
            let roots = collect_incremental_roots(library_paths, protection).await;
            let resolved =
                incremental_scan_targets_for_roots(&roots, paths, ignore_hidden, protection).await;
            if resolved.is_empty() {
                debug!(
                    library = %lib.name,
                    library_id = %lib.id,
                    "Incremental scan had no surviving target paths; skipping without full-library fallback"
                );
                return None;
            }
            let sidecars = if changed_sidecars.is_empty() {
                HashSet::new()
            } else {
                rebase_changed_sidecars_for_roots(&roots, changed_sidecars, protection).await
            };
            (resolved, sidecars)
        }
        None => {
            let targets = minimize_scan_candidates(library_paths.iter().cloned().collect())
                .into_iter()
                .map(ScanTarget::RecursiveDir)
                .collect();
            let sidecars = if changed_sidecars.is_empty() {
                HashSet::new()
            } else {
                let roots = collect_incremental_roots(library_paths, protection).await;
                if roots.is_empty() {
                    changed_sidecars.clone()
                } else {
                    rebase_changed_sidecars_for_roots(&roots, changed_sidecars, protection).await
                }
            };
            (targets, sidecars)
        }
    };
    if ignore_hidden {
        sidecars.retain(|path| !sidecar_is_hidden_under_roots(library_paths, path));
    }
    Some((targets, sidecars))
}

pub fn is_sidecar_file(path: &Path) -> bool {
    emby_scanner::formats::is_nfo_file(path)
        || emby_scanner::formats::is_subtitle_file(path)
        || emby_scanner::formats::is_image_file(path)
        || emby_scanner::formats::is_mediainfo_sidecar_file(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[tokio::test]
    async fn incremental_targets_follow_safe_symlinked_subdirs_and_reject_cycles_or_root_escapes()
    -> std::io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let library = tmp.path().join("library");
        let nested_root = tmp.path().join("other_root");
        let external = tmp.path().join("nas_volume").join("SciFi");
        let external_file = tmp.path().join("nas_volume").join("movie.mkv");
        tokio::fs::create_dir_all(library.join("Show")).await?;
        tokio::fs::create_dir_all(&nested_root).await?;
        tokio::fs::create_dir_all(&external).await?;
        tokio::fs::write(&external_file, b"video").await?;

        let safe_dir_link = library.join("MountedSciFi");
        let cycle_to_root = library.join("Show").join("cycle_root");
        let cycle_to_parent = library.join("Show").join("cycle_parent");
        let link_to_other_root = library.join("link_other_root");
        let file_link = library.join("MovieLink.mkv");
        let dangling_link = library.join("dangling_mount");

        std::os::unix::fs::symlink(&external, &safe_dir_link)?;
        std::os::unix::fs::symlink(&library, &cycle_to_root)?;
        std::os::unix::fs::symlink(library.join("Show"), &cycle_to_parent)?;
        std::os::unix::fs::symlink(&nested_root, &link_to_other_root)?;
        std::os::unix::fs::symlink(&external_file, &file_link)?;
        std::os::unix::fs::symlink(tmp.path().join("missing"), &dangling_link)?;

        let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
        let roots = vec![library.clone(), nested_root.clone()];

        // 1. Safe symlinked subdirectory emits RecursiveDir instead of ShallowDir(root).
        let targets = incremental_scan_targets_async(
            &roots,
            &HashSet::from([safe_dir_link.clone()]),
            &protection,
        )
        .await;
        assert_eq!(targets, vec![ScanTarget::RecursiveDir(safe_dir_link)]);

        // 2. Active-ancestor cycles and links to configured roots are rejected (None).
        for unsafe_link in [cycle_to_root, cycle_to_parent, link_to_other_root] {
            let targets = incremental_scan_targets_async(
                &roots,
                &HashSet::from([unsafe_link.clone()]),
                &protection,
            )
            .await;
            assert!(
                targets.is_empty(),
                "unsafe symlink {} must not produce a scan target, got {:?}",
                unsafe_link.display(),
                targets
            );
        }

        // 3. Symlink to regular file in root and dangling symlink still map to ShallowDir(root).
        for non_dir_link in [file_link, dangling_link] {
            let targets = incremental_scan_targets_async(
                &roots,
                &HashSet::from([non_dir_link.clone()]),
                &protection,
            )
            .await;
            assert_eq!(
                targets,
                vec![ScanTarget::ShallowDir(library.clone())],
                "non-dir symlink {}",
                non_dir_link.display()
            );
        }

        Ok(())
    }

    #[test]
    fn mediainfo_sidecars_are_recognized_and_collapsed_to_parent_dir() {
        let dir = Path::new("/media/Movies/Dune (2021)");
        for name in [
            "Dune-mediainfo.json",
            "Dune.mediainfo.json",
            "Dune.strm-mediainfo.json",
            "DUNE.MEDIAINFO.JSON",
        ] {
            let sidecar = dir.join(name);
            assert!(is_sidecar_file(&sidecar), "{name}");
            assert_eq!(
                collapse_incremental_target_dir(&sidecar),
                dir.to_path_buf(),
                "{name}"
            );
        }
        for other in ["metadata.json", "mediainfo.json", "-mediainfo.json"] {
            let path = dir.join(other);
            assert!(!is_sidecar_file(&path), "{other}");
            assert_eq!(collapse_incremental_target_dir(&path), path, "{other}");
        }
    }
}
